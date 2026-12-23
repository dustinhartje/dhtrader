"""Storage abstraction layer wrapping MongoDB persistence (dhmongo).

This module provides high-level storage functions for candles, trades,
backtests, indicators, and events. It abstracts the underlying MongoDB
implementation (dhmongo.py) to allow future migration to different storage
solutions without changing higher-level code.

Core datetime-calculation utilities (expected_candle_datetimes,
next_candle_start) are imported from dhcommon, which provides the base
utility layer with no storage dependencies.
"""

import json
import re
import time
from collections import Counter, defaultdict, namedtuple
from datetime import datetime as dt
from datetime import timedelta
from copy import deepcopy
import logging
from pathlib import Path
from typing import Generator
from .dhtypes import (
    Candle, Event, IndicatorDataPoint, LeanCandle, Symbol, IndicatorSMA,
    IndicatorEMA, IndicatorRSI, IndicatorDerivedSMA, Trade, TradeSeries,
    TradePlan, StoredImage)
from .dhcommon import (
    dt_as_str, dt_as_dt, dt_from_epoch, dt_to_epoch, valid_timeframe,
    this_candle_start, summarize_candles, log_say, sort_dict,
    rangify_candle_times, expected_candle_datetimes, new_uuid,
    ProgBar, OperationTimer,
    DEFAULT_OBJ_NAME, MARKET_ERAS)
from . import dhmongo as dhm

# All collection names owned by dhtrader classes.  Custom document
# functions refuse to operate on any collection listed here.
# Add new managed collections here when new classes are introduced.
COLLECTIONS: dict = {
    "trades": "trades",
    "tradeseries": "tradeseries",
    "backtests": "backtests",
    "tradeplans": "tradeplans",
    "ind_meta": "indicators_meta",
    "ind_dps": "indicators_datapoints",
    "images": "images",
}

# Regex patterns for dynamically named managed collections.
# Add new patterns here when new dynamic collections are introduced.
# gridfs pattern is scoped to the images bucket prefix so other
# collections with 'files' or 'chunks' in the name are not blocked.
COLL_PATTERNS: dict = {
    "candles": re.compile(r"candles_.+_.+"),
    "events": re.compile(r"events_.+"),
    "gridfs": re.compile(
        rf"^{re.escape(COLLECTIONS['images'])}\.("
        r"files|chunks)$"
    ),
}

# Cache for Symbol instances to avoid repeated creation
SYMBOL_CACHE = {}

log = logging.getLogger("dhstore")
log.addHandler(logging.NullHandler())


def _require_stored_id(record: dict, id_field: str, object_type: str,
                       *, function_name: str) -> str:
    """Reject missing or blank stored identity fields before reconstruction."""
    stored_id = record.get(id_field)
    if not isinstance(stored_id, str) or not stored_id.strip():
        log.critical(
            "%s: invalid stored %s.%s=%r",
            function_name, object_type, id_field, stored_id,
        )
        raise ValueError(
            f"{function_name}: stored {object_type} {id_field} must be "
            f"a non-empty string; got {stored_id!r}"
        )
    return stored_id


##############################################################################
# Progress bar helper functions
def start_progbar(show_progress: bool, total: int,
                  desc: str) -> ProgBar:
    """Start a progress bar if show_progress is True and total > 0.

    Returns ProgBar object or None.
    """
    if show_progress and total > 0:
        return ProgBar(total=total, desc=desc)
    return None


def update_progbar(pbar: ProgBar, index: int, total: int,
                   update_every: int = 500):
    """Update progress bar at intervals and at final item."""
    if pbar is not None and (index % update_every == 0 or
                             index == total):
        pbar.update(index)


def finish_progbar(pbar: ProgBar):
    """Finish and cleanup progress bar if it exists."""
    if pbar is not None:
        pbar.finish()


##############################################################################
# Non-class specific functions
def list_mongo_collections():
    """Return a list of all collection names in the MongoDB database."""
    return dhm.list_collections()


def drop_mongo_collection(collection: str):
    """Wipe all data from the named mongo collection (brute force cleanup).

    WIELD THIS POWER CAREFULLY!!!
    """
    return dhm.drop_collection(collection=collection)


def get_all_records_by_collection(collection: str,
                                  limit=0,
                                  show_progress: bool = False,
                                  ):
    """Return raw records from a collection without rebuilding dhtrader types.

    limit defaults to 0 which returns all records.
    """
    return dhm.get_all_records_by_collection(collection=collection,
                                             limit=limit,
                                             show_progress=show_progress)


##############################################################################
# Custom document functions (non-class-specific collections)

def _guard_managed_collection(collection: str, func_name: str):
    """Raise ValueError if collection is managed by a dhtrader class.

    Guards against accidental writes or deletes to class-owned collections
    (COLLECTIONS dict) or dynamically named managed collections
    (COLL_PATTERNS dict).
    """
    if collection in COLLECTIONS.values():
        log.critical(
            f"{func_name}: collection {collection!r} is a managed "
            "collection and cannot be used with custom document functions"
        )
        raise ValueError(
            f"collection {collection!r} is managed by a dhtrader class "
            "and cannot be used with custom document functions"
        )
    for pattern_name, pattern in COLL_PATTERNS.items():
        if pattern.search(collection):
            log.critical(
                f"{func_name}: collection {collection!r} matches managed "
                f"pattern {pattern_name!r} and cannot be used with "
                "custom document functions"
            )
            raise ValueError(
                f"collection {collection!r} matches managed pattern "
                f"{pattern_name!r} and cannot be used with custom "
                "document functions"
            )


def store_custom_documents(collection: str,
                           documents: list,
                           ):
    """Store a list of plain dicts in a non-managed collection.

    Args:
        collection: Target collection name.  Must not be a
            managed (class-owned) collection.
        documents: Non-empty list of dicts to store.

    Raises:
        ValueError: If collection is managed, documents is
            empty, any element is not a dict, or any element
            cannot be serialized to JSON.

    Returns:
        list: Mongo result dicts, one per document stored.
    """
    log.info(
        f"store_custom_documents: collection={collection!r}, "
        f"count={len(documents)}"
    )
    # Guard against writes to managed (class-owned) collections.
    _guard_managed_collection(collection, "store_custom_documents")

    # Validate inputs before touching storage.
    if not documents:
        log.critical(
            "store_custom_documents: documents list is empty"
        )
        raise ValueError(
            "store_custom_documents: documents must be a non-empty list"
        )
    for i, doc in enumerate(documents):
        if not isinstance(doc, dict):
            # Attempt to coerce the object to a dict before failing.
            # Try vars() for objects with __dict__, then dict() for
            # mappings and iterables of (key, value) pairs.
            converted = None
            try:
                converted = dict(vars(doc))
            except TypeError:
                pass
            if converted is None:
                try:
                    converted = dict(doc)
                except (TypeError, ValueError):
                    pass
            if converted is None:
                log.critical(
                    f"store_custom_documents: element {i} cannot be "
                    f"converted to dict: {type(doc)}"
                )
                raise ValueError(
                    f"store_custom_documents: element {i} cannot be "
                    f"converted to dict, got {type(doc)}"
                )
            log.debug(
                f"store_custom_documents: element {i} coerced from "
                f"{type(doc)} to dict"
            )
            documents[i] = converted
            doc = documents[i]
        try:
            json.dumps(doc)
        except (TypeError, ValueError) as exc:
            log.critical(
                f"store_custom_documents: element {i} is not "
                f"JSON-serializable: {exc}"
            )
            raise ValueError(
                f"store_custom_documents: element {i} is not "
                f"JSON-serializable: {exc}"
            ) from exc
        # Require a non-blank 'name' field on every document so
        # doc_id can be prefixed meaningfully and records are
        # always identifiable by name in storage.
        name_val = doc.get("name")
        if not name_val or not str(name_val).strip():
            log.critical(
                f"store_custom_documents: element {i} has no "
                "valid 'name' field"
            )
            raise ValueError(
                f"store_custom_documents: element {i} must have "
                "a non-blank 'name' field"
            )

    # Assign a unique doc_id to each document that does not already have
    # one.  doc_id is generated here (not in dhmongo) so the caller can
    # reference it before storage completes.  The doc_id is prefixed
    # with the document's name attribute (if present) to aid debugging.
    for doc in documents:
        if not doc.get("doc_id"):
            name_prefix = str(doc["name"]).strip()
            while True:
                candidate = f"{name_prefix}_{new_uuid()}"
                existing = dhm.get_custom_documents_by_field(
                    collection=collection,
                    field="doc_id",
                    value=candidate,
                    limit=1,
                )
                if not existing:
                    break
            doc["doc_id"] = candidate

    # Store each document via upsert and collect results.
    time_store = time.perf_counter()
    results = []
    for doc in documents:
        result = dhm.store_custom_document(
            document=doc,
            collection=collection,
        )
        results.append(result)
    log.debug(
        f"store_custom_documents: storage loop elapsed "
        f"{time.perf_counter() - time_store:.6f}s"
    )

    log.info(
        f"store_custom_documents: stored {len(results)} documents "
        f"to {collection!r}"
    )
    return results


def delete_custom_documents_by_field(collection: str,
                                     field: str,
                                     value,
                                     *,
                                     database: str = None,
                                     ):
    """Delete documents matching field==value from a non-managed collection.

    Args:
        collection: Target collection name.
        field: Document field to match on.
        value: Value to match.
        database: Optional database name on the existing Mongo client.

    Raises:
        ValueError: If collection is managed.

    Returns:
        pymongo DeleteResult.
    """
    log.info(
        f"delete_custom_documents_by_field: collection={collection!r}, "
        f"field={field!r}, value={value!r}"
    )
    # Guard against deletes from managed (class-owned) collections.
    _guard_managed_collection(
        collection, "delete_custom_documents_by_field"
    )

    time_delete = time.perf_counter()
    delete_args = {
        "collection": collection,
        "field": field,
        "value": value,
    }
    if database is not None:
        delete_args["database"] = database
    result = dhm.delete_custom_documents_by_field(**delete_args)
    log.debug(
        f"delete_custom_documents_by_field: delete elapsed "
        f"{time.perf_counter() - time_delete:.6f}s"
    )

    log.info(
        f"delete_custom_documents_by_field: deleted "
        f"{result.deleted_count} documents from {collection!r}"
    )
    return result


def list_custom_documents(collection: str,
                          field: str = None,
                          value=None,
                          limit: int = 0,
                          ):
    """Return a list of dicts from a non-managed collection.

    If field and value are provided, filters by that field.
    If neither is provided, returns all documents.  limit=0
    means no limit.

    Raises:
        ValueError: If collection is managed.

    Returns:
        list of dicts.
    """
    log.info(
        f"list_custom_documents: collection={collection!r}, "
        f"field={field!r}, value={value!r}, limit={limit}"
    )
    _guard_managed_collection(collection, "list_custom_documents")

    if field is not None:
        results = dhm.get_custom_documents_by_field(
            collection=collection,
            field=field,
            value=value,
            limit=limit,
        )
    else:
        results = dhm.get_all_custom_documents(
            collection=collection,
            limit=limit,
        )

    log.info(
        f"list_custom_documents: returning {len(results)} documents "
        f"from {collection!r}"
    )
    return results


def get_custom_documents_by_field(collection: str,
                                  field: str,
                                  value,
                                  limit: int = 0,
                                  *,
                                  database: str = None,
                                  ):
    """Return documents matching field==value from a non-managed collection.

    Args:
        collection: Source collection name.
        field: Document field to filter on.
        value: Value to match.
        limit: Maximum number of results (0 = no limit).
        database: Optional database name on the existing Mongo client.

    Raises:
        ValueError: If collection is managed.

    Returns:
        list of dicts.
    """
    log.info(
        f"get_custom_documents_by_field: collection={collection!r}, "
        f"field={field!r}, value={value!r}, limit={limit}"
    )
    _guard_managed_collection(
        collection, "get_custom_documents_by_field"
    )
    query_args = {
        "collection": collection,
        "field": field,
        "value": value,
        "limit": limit,
    }
    if database is not None:
        query_args["database"] = database
    results = dhm.get_custom_documents_by_field(**query_args)
    log.info(
        f"get_custom_documents_by_field: returning {len(results)} "
        f"documents from {collection!r}"
    )
    return results


def bulk_upsert_documents(
        collection: str,
        documents: list,
        identity_field: str,
        *,
        database: str = None,
        ) -> dict:
    """Store or replace a batch of custom documents.

    Reject managed collections and delegate validation and ordered writes
    to dhmongo.bulk_upsert_documents(). Return its write summary.
    """
    count = len(documents) if isinstance(documents, (list, tuple)) else None
    log.info(
        f"bulk_upsert_documents: collection={collection!r}, "
        f"identity_field={identity_field!r}, count={count!r}"
    )
    _guard_managed_collection(collection, "bulk_upsert_documents")

    result = dhm.bulk_upsert_documents(
        collection=collection,
        documents=documents,
        identity_field=identity_field,
        database=database,
    )
    log.info(
        f"bulk_upsert_documents: attempted {result['attempted_count']} "
        f"documents in {collection!r}"
    )
    return result


def iter_custom_documents_by_field(
        collection: str,
        field: str,
        value,
        *,
        database: str = None,
        batch_size: int = 1000,
        limit: int = 0,
        ) -> Generator[dict, None, None]:
    """Return a closable iterator for custom documents matching a field."""
    log.info(
        f"iter_custom_documents_by_field: collection={collection!r}, "
        f"field={field!r}, value={value!r}, batch_size={batch_size}, "
        f"limit={limit}"
    )
    _guard_managed_collection(
        collection, "iter_custom_documents_by_field"
    )
    result = dhm.iter_custom_documents_by_field(
        collection=collection,
        field=field,
        value=value,
        database=database,
        batch_size=batch_size,
        limit=limit,
    )
    log.info(
        f"iter_custom_documents_by_field: returned iterator for "
        f"{collection!r}"
    )
    return result


def verify_database_configuration(
        configuration: dict, *, database: str = None) -> dict:
    """Check configured Mongo storage against expectations.

    Pass the dictionary loaded from the provisioning JSON. Omit database to
    inspect every configured database, or select one by name. Return
    {"ok": bool, "issues": list}; see dhmongo.verify_database_configuration
    for issue fields. Configuration, connection, and permission errors
    propagate. This explicit preflight does not automatically prevent writes.

    See README.md, "Checking Your MongoDB Setup", for connection setup,
    configuration examples, and guidance on interpreting the results.
    """
    log.info("verify_database_configuration: database=%r", database)
    result = dhm.verify_database_configuration(
        configuration, database=database,
    )
    log.info(
        "verify_database_configuration: ok=%s, issues=%s",
        result["ok"], len(result["issues"]),
    )
    return result


def count_records(collection: str,
                  query: dict = None,
                  *,
                  database: str = None,
                  ) -> int:
    """Count matching documents in a non-managed collection.

    Omission of database uses dhtrader's existing primary database.
    """
    log.info(
        f"count_records: collection={collection!r}, query={query!r}"
    )
    _guard_managed_collection(collection, "count_records")

    if database is None:
        result = dhm.count_records(collection=collection, query=query)
    else:
        result = dhm.count_records(
            collection=collection,
            query=query,
            database=database,
        )
    log.info(
        f"count_records: returning {result} documents from {collection!r}"
    )
    return result


def get_all_custom_documents(collection: str,
                             limit: int = 0,
                             ):
    """Return all documents from a non-managed collection.

    Args:
        collection: Source collection name.
        limit: Maximum number of results (0 = no limit).

    Raises:
        ValueError: If collection is managed.

    Returns:
        list of dicts.
    """
    log.info(
        f"get_all_custom_documents: collection={collection!r}, "
        f"limit={limit}"
    )
    _guard_managed_collection(collection, "get_all_custom_documents")
    results = dhm.get_all_custom_documents(
        collection=collection,
        limit=limit,
    )
    log.info(
        f"get_all_custom_documents: returning {len(results)} documents "
        f"from {collection!r}"
    )
    return results


def review_custom_documents(collection: str,
                            field: str = None,
                            value=None,
                            limit: int = 20,
                            ):
    """Print a human-readable summary of documents from a non-managed
    collection.  Intended for interactive/CLI use.

    Raises:
        ValueError: If collection is managed.
    """
    log.info(
        f"review_custom_documents: collection={collection!r}, "
        f"field={field!r}, value={value!r}, limit={limit}"
    )
    _guard_managed_collection(collection, "review_custom_documents")

    docs = list_custom_documents(
        collection=collection,
        field=field,
        value=value,
        limit=limit,
    )

    print(f"\n--- review_custom_documents: {collection!r} "
          f"({len(docs)} documents) ---")
    for doc in docs:
        # Strip the internal MongoDB _id from display output.
        display = {k: v for k, v in doc.items() if k != "_id"}
        print(json.dumps(display, indent=2, default=str))
    print("---\n")

    log.info(
        f"review_custom_documents: displayed {len(docs)} documents "
        f"from {collection!r}"
    )


##############################################################################
# Image storage (GridFS)

# Named tuple returned by get_image_by_id; contains everything a web
# server needs to serve an image without any further lookups.
ImageResponse = namedtuple(
    "ImageResponse",
    ["data", "content_type", "filename", "metadata"],
)


def store_images(
        images: list,
        bucket: str = COLLECTIONS["images"],
        ) -> list:
    """Store StoredImage objects and their binary data in GridFS.

    image_id is set on each StoredImage at object creation time and is used
    as the stable retrieval key.  Binary data is stored in GridFS; this
    function stores no binary attributes on the objects themselves.

    Args:
        images: List of (StoredImage, bytes) tuples, one per image.
            image_id must be set before calling (set at creation
            without hyphens).
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        list: image_id strings from the stored objects, one per image.

    Raises:
        ValueError: If images list is empty, any item is not a 2-tuple,
            or any StoredImage.image_id is not set.
        TypeError: If any tuple's first element is not a StoredImage
            or second element is not bytes.
    """
    log.info(
        f"store_images: bucket={bucket!r}, count={len(images)}"
    )
    if not images:
        log.critical(
            "store_images: images list is empty"
        )
        raise ValueError(
            "store_images: images must be a non-empty list"
        )
    # Validate all tuples before any storage begins so no partial
    # writes occur due to a bad entry later in the list.
    for i, item in enumerate(images):
        if not isinstance(item, tuple) or len(item) != 2:
            log.critical(
                f"store_images: item at index {i} is not a 2-tuple: "
                f"{item!r}"
            )
            raise ValueError(
                f"store_images: each item must be a (StoredImage, bytes) "
                f"tuple; item at index {i} is invalid"
            )
        image, data = item
        if not isinstance(image, StoredImage):
            log.critical(
                f"store_images: item[{i}][0] is not a StoredImage: "
                f"{type(image)!r}"
            )
            raise TypeError(
                f"store_images: item at index {i} first element must be "
                f"a StoredImage instance"
            )
        if not isinstance(data, bytes):
            log.critical(
                f"store_images: item[{i}][1] is not bytes: "
                f"{type(data)!r}"
            )
            raise TypeError(
                f"store_images: item at index {i} second element must be "
                f"bytes"
            )
        if not image.image_id:
            log.critical(
                f"store_images: item[{i}] StoredImage has no image_id"
            )
            raise ValueError(
                f"store_images: item at index {i} StoredImage.image_id "
                f"must be set before storing"
            )

    results = []
    time_store = time.perf_counter()
    for image, data in images:
        metadata = image.to_clean_dict()
        returned_image_id = dhm.store_image(
            image_data=data,
            metadata=metadata,
            bucket=bucket,
        )
        results.append(returned_image_id)
        log.debug(
            f"store_images: stored image_id={returned_image_id!r}"
        )
    log.debug(
        f"store_images: storage loop elapsed "
        f"{time.perf_counter() - time_store:.6f}s"
    )
    log.info(
        f"store_images: stored {len(results)} images "
        f"in bucket={bucket!r}"
    )
    return results


def get_image_data(
        image_id: str,
        bucket: str = COLLECTIONS["images"],
        ) -> bytes:
    """Retrieve raw binary data for a stored image by image_id.

    Args:
        image_id: The stable image_id assigned at object creation.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        bytes: Raw binary content of the stored image.

    Raises:
        KeyError: If no image with the given image_id is found.
    """
    log.info(
        f"get_image_data: image_id={image_id!r}, bucket={bucket!r}"
    )
    result = dhm.get_image_data(image_id=image_id, bucket=bucket)
    log.info(
        f"get_image_data: returned {len(result)} bytes "
        f"for image_id={image_id!r}"
    )
    return result


def get_image_by_id(
        image_id: str,
        bucket: str = COLLECTIONS["images"],
        ) -> ImageResponse:
    """Retrieve everything needed to serve an image via a web endpoint.

    Performs a single round-trip to GridFS, returning binary data,
    content type, filename, and full metadata in one ImageResponse.
    The calling web server only needs image_id; no further lookups
    are required.

    Args:
        image_id: The stable image_id assigned at object creation.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        ImageResponse: Named tuple with fields:
            data (bytes): Raw binary content ready to stream.
            content_type (str): MIME type for Content-Type header.
            filename (str or None): Filename for Content-Disposition.
            metadata (StoredImage): Full metadata object.

    Raises:
        KeyError: If no image with the given image_id is found.
    """
    log.info(
        f"get_image_by_id: image_id={image_id!r}, bucket={bucket!r}"
    )
    data, meta_dict = dhm.get_image_by_id(
        image_id=image_id, bucket=bucket
    )
    _require_stored_id(
        meta_dict, "image_id", "StoredImage",
        function_name="get_image_by_id",
    )
    _require_stored_id(
        meta_dict, "uniq_id", "StoredImage",
        function_name="get_image_by_id",
    )
    stored_image = StoredImage.from_dict(meta_dict)
    log.info(
        f"get_image_by_id: returned {len(data)} bytes "
        f"for image_id={image_id!r}"
    )
    return ImageResponse(
        data=data,
        content_type=stored_image.content_type,
        filename=stored_image.filename,
        metadata=stored_image,
    )


def get_images_metadata_by_field(
        field: str,
        value,
        bucket: str = COLLECTIONS["images"],
        ) -> list:
    """Retrieve StoredImage metadata objects matching field==value.

    Binary data is not loaded; call load_data() on each returned
    object to retrieve bytes.

    Args:
        field: Metadata field name to filter on.
        value: Value to match.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        list of StoredImage objects (metadata only, no binary data).
    """
    log.info(
        f"get_images_metadata_by_field: field={field!r}, "
        f"value={value!r}, bucket={bucket!r}"
    )
    metadata_list = dhm.get_image_metadata_by_field(
        field=field, value=value, bucket=bucket
    )
    for metadata in metadata_list:
        _require_stored_id(
            metadata, "image_id", "StoredImage",
            function_name="get_images_metadata_by_field",
        )
        _require_stored_id(
            metadata, "uniq_id", "StoredImage",
            function_name="get_images_metadata_by_field",
        )
    results = [StoredImage.from_dict(m) for m in metadata_list]
    log.info(
        f"get_images_metadata_by_field: returning {len(results)} "
        f"images for {field}={value!r}"
    )
    return results


def list_images(
        field: str = None,
        value=None,
        bucket: str = COLLECTIONS["images"],
        ) -> list:
    """Return a list of StoredImage metadata objects.

    If field and value are provided, filters by that field.
    If neither is provided, returns all images.  Binary data
    is not loaded; call load_data() on each object to retrieve bytes.

    Args:
        field: Optional metadata field name to filter on.
        value: Optional value to match.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        list of StoredImage objects.
    """
    log.info(
        f"list_images: field={field!r}, value={value!r}, "
        f"bucket={bucket!r}"
    )
    if field is not None and value is not None:
        metadata_list = dhm.get_image_metadata_by_field(
            field=field, value=value, bucket=bucket
        )
    else:
        # No filter: scan all files in the bucket.
        files_coll = dhm.db[f"{bucket}.files"]
        docs = list(files_coll.find({}))
        metadata_list = [doc.get("metadata", {}) for doc in docs]
    results = [StoredImage.from_dict(m) for m in metadata_list]
    log.info(
        f"list_images: returning {len(results)} images "
        f"from bucket={bucket!r}"
    )
    return results


def delete_images_by_field(
        field: str,
        value,
        bucket: str = COLLECTIONS["images"],
        ) -> int:
    """Delete stored images whose metadata matches field==value.

    Args:
        field: Metadata field name to match on.
        value: Value to match.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        int: Count of images deleted.
    """
    log.info(
        f"delete_images_by_field: field={field!r}, value={value!r}, "
        f"bucket={bucket!r}"
    )
    time_delete = time.perf_counter()
    count = dhm.delete_images_by_field(
        field=field, value=value, bucket=bucket
    )
    log.debug(
        f"delete_images_by_field: delete elapsed "
        f"{time.perf_counter() - time_delete:.6f}s"
    )
    log.info(
        f"delete_images_by_field: deleted {count} images "
        f"matching {field}={value!r} from bucket={bucket!r}"
    )
    return count


def delete_images_by_image_id(
        image_ids: list,
        bucket: str = COLLECTIONS["images"],
        ) -> int:
    """Delete stored images by their image_id values.

    Args:
        image_ids: List of image_id strings to delete.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].

    Returns:
        int: Count of images actually deleted.
    """
    log.info(
        f"delete_images_by_image_id: count={len(image_ids)}, "
        f"bucket={bucket!r}"
    )
    time_delete = time.perf_counter()
    count = dhm.delete_images_by_image_id(
        image_ids=image_ids, bucket=bucket
    )
    log.debug(
        f"delete_images_by_image_id: delete elapsed "
        f"{time.perf_counter() - time_delete:.6f}s"
    )
    log.info(
        f"delete_images_by_image_id: deleted {count} images "
        f"from bucket={bucket!r}"
    )
    return count


def review_images(
        field: str = None,
        value=None,
        limit: int = 20,
        bucket: str = COLLECTIONS["images"],
        ):
    """Print a human-readable summary of stored image metadata.

    Intended for interactive/CLI use.  Binary data is not loaded.

    Args:
        field: Optional metadata field name to filter on.
        value: Optional value to match.
        limit: Maximum number of images to display.  0 means no limit.
        bucket: GridFS bucket prefix.  Defaults to COLLECTIONS["images"].
    """
    log.info(
        f"review_images: field={field!r}, value={value!r}, "
        f"limit={limit}, bucket={bucket!r}"
    )
    images = list_images(field=field, value=value, bucket=bucket)
    if limit > 0:
        images = images[:limit]
    print(
        f"\n--- review_images: bucket={bucket!r} "
        f"({len(images)} images) ---"
    )
    for img in images:
        display = img.to_clean_dict()
        print(json.dumps(display, indent=2, default=str))
    print("---\n")
    log.info(
        f"review_images: displayed {len(images)} images "
        f"from bucket={bucket!r}"
    )


def store_image_from_path(
        filepath: str,
        content_type: str = "image/jpeg",
        description: str = None,
        parent_collection: str = None,
        parent_id_field: str = None,
        parent_id_value=None,
        tags: list = None,
        bucket: str = COLLECTIONS["images"],
        ) -> str:
    """Read a file from disk and store it as a StoredImage in GridFS.

    The filename stem (without extension) is used as the StoredImage name,
    which is also used to build a unique image_id at object creation time.

    Args:
        filepath: Path to the image file on disk.
        content_type: MIME type string.  Defaults to "image/jpeg".
        description: Optional human-readable description.
        parent_collection: Collection name of the parent document.
        parent_id_field: Field name of the parent's unique ID.
        parent_id_value: Value of the parent's unique ID.
        tags: Optional list of string tags.
        bucket: GridFS bucket prefix.

    Returns:
        str: The image_id assigned to the stored StoredImage object.
    """
    p = Path(filepath)
    # Use the filename stem as the descriptive name so image_id
    # reflects the original file's role (e.g., chart name).
    name = p.stem
    log.info(
        f"store_image_from_path: filepath={str(p)!r}, "
        f"name={name!r}, bucket={bucket!r}"
    )
    image = StoredImage(
        name=name,
        content_type=content_type,
        filename=p.name,
        description=description,
        parent_collection=parent_collection,
        parent_id_field=parent_id_field,
        parent_id_value=parent_id_value,
        tags=tags,
    )
    data = p.read_bytes()
    store_images([(image, data)], bucket=bucket)
    log.info(
        f"store_image_from_path: stored image_id={image.image_id!r}"
    )
    return image.image_id


##############################################################################
# Cross-collection integrity checks

# Collections to skip when checking for missing name attributes.
# Populate with collection names that legitimately have no name field.
# images.chunks stores raw binary GridFS chunk data and has no name
# field at any level.  images.files stores StoredImage metadata where
# name lives under metadata.name (not at root); it is checked via a
# separate query branch in check_integrity_no_nameless_objects rather
# than being skipped entirely.
MISSING_NAME_IGNORE_COLLECTIONS: list = [
    "images.chunks",
]
FUTURE_DATETIMES_IGNORE_COLLECTIONS: list = ['events_ES']


def _is_datetime_string(value):
    """Return True when value can be parsed by dt_as_dt() and is not None."""
    try:
        return False if dt_as_dt(value) is None else True
    except Exception:
        return False


def _is_epoch_int(value):
    """Return True when value appears to be a Unix epoch second integer."""
    if not isinstance(value, int):
        return False
    # 1980-01-01 through 2200-01-01 captures realistic storage bounds.
    return 315532800 <= value <= 7258118400


def _detect_temporal_fields(collection: str,
                            sample_limit: int = 20):
    """Detect datetime-like string fields and epoch-like int fields.

    Samples a small number of records in the collection and inspects field
    values to identify candidates for temporal integrity checks.
    """
    samples = dhm.get_all_records_by_collection(collection=collection,
                                                limit=sample_limit)
    dt_string_fields = set()
    epoch_int_fields = set()
    # Infer field types from a small sample rather than hardcoding —
    # different collections may store dates in different fields.
    for doc in samples:
        for field, value in doc.items():
            if field == "_id":
                continue
            if _is_datetime_string(value):
                dt_string_fields.add(field)
            elif _is_epoch_int(value):
                epoch_int_fields.add(field)

    return {
        "dt_string_fields": sorted(dt_string_fields),
        "epoch_int_fields": sorted(epoch_int_fields),
        "samples_checked": len(samples),
    }


def check_integrity_future_datetimes():
    """Identify documents with datetime attributes set in the future.

    Dynamically samples each collection to detect fields containing
    datetime strings (formatted like dt_as_str()) and integer epoch
    seconds. Each collection is queried once for documents with any of
    those fields after the scan-start time to capture potential
    violations, which are then rechecked against the post-query
    completion time so writes during the test are not reported.

    Returns:
        dict: Results with keys status, total_issues,
        issues_by_collection, and detected_fields_by_collection.
    """
    # First capture documents written after this test starts (now_epoch)
    now_epoch = dt_to_epoch(dt.now())
    now_str = dt_as_str(dt_from_epoch(now_epoch))
    issues_by_collection = {}
    detected_fields_by_collection = {}
    total_issues = 0

    for coll in list_mongo_collections():
        if coll in FUTURE_DATETIMES_IGNORE_COLLECTIONS:
            continue
        detected = _detect_temporal_fields(collection=coll)
        detected_fields_by_collection[coll] = detected
        found = []

        thresholds = {
            field: now_epoch for field in detected["epoch_int_fields"]
        }
        thresholds.update({
            field: now_str for field in detected["dt_string_fields"]
        })
        docs = dhm.find_documents_above_values(
            collection=coll, thresholds=thresholds,
        )
        # Recheck violations against post-query completion time to filter
        # out any documents that were written while the test is running.
        checked_epoch = dt_to_epoch(dt.now())
        checked_dt = dt.now()
        for epoch_field in detected["epoch_int_fields"]:
            for doc in docs:
                value = doc.get(epoch_field)
                if not _is_epoch_int(value) or value <= checked_epoch:
                    continue
                found.append({
                    "collection": coll,
                    "field": epoch_field,
                    "value": value,
                    "name": doc.get("name"),
                    "_id": str(doc.get("_id")),
                })
        for field in detected["dt_string_fields"]:
            for doc in docs:
                value = doc.get(field)
                if (
                        not _is_datetime_string(value)
                        or dt_as_dt(value) <= checked_dt):
                    continue
                found.append({
                    "collection": coll,
                    "field": field,
                    "value": value,
                    "name": doc.get("name"),
                    "_id": str(doc.get("_id")),
                })

        if found:
            issues_by_collection[coll] = found
            total_issues += len(found)

    status = "OK" if total_issues == 0 else "ERRORS"
    return {
        "status": status,
        "total_issues": total_issues,
        "issues_by_collection": issues_by_collection,
        "detected_fields_by_collection": detected_fields_by_collection,
    }


def check_integrity_no_test_orphans():
    """Identify documents with TEST or DELETEME in their name attribute.

    Dynamically checks all collections in MongoDB for documents where
    the name field contains 'TEST' or 'DELETEME'.  These strings
    indicate leftover unit test objects that must not persist in any
    non-test environment.  Does not modify any data.

    Returns:
        dict: Results with keys status, total_issues,
        and issues_by_collection.
    """
    issues_by_collection = {}
    total_issues = 0

    for coll in list_mongo_collections():
        docs = dhm.find_documents_by_field_regex(
            collection=coll, field="name", regex="TEST|DELETEME",
        )
        if docs:
            found = [
                {
                    "collection": coll,
                    "name": doc.get("name"),
                    "_id": str(doc.get("_id")),
                }
                for doc in docs
            ]
            issues_by_collection[coll] = found
            total_issues += len(found)

    status = "OK" if total_issues == 0 else "ERRORS"
    return {
        "status": status,
        "total_issues": total_issues,
        "issues_by_collection": issues_by_collection,
    }


def check_integrity_no_nameless_objects(ignore=None):
    """Identify documents missing a non-null, non-empty name attribute.

    Dynamically checks all collections in MongoDB for documents where
    the name field is absent, null, or an empty string.  Collections
    in the ignore list are bypassed entirely.  Does not modify any data.

    Args:
        ignore: List of collection name strings to skip.
            Defaults to MISSING_NAME_IGNORE_COLLECTIONS.

    Returns:
        dict: Results with keys status, total_issues,
        issues_by_collection, sample_issues_by_collection,
        and skipped_collections.
    """
    if ignore is None:
        ignore = MISSING_NAME_IGNORE_COLLECTIONS
    issues_by_collection = {}
    sample_issues_by_collection = {}
    skipped_collections = []
    total_issues = 0

    for coll in list_mongo_collections():
        if coll in ignore:
            skipped_collections.append(coll)
            continue
        # images.files stores name under metadata.name (GridFS layout);
        # every other collection stores name at the document root.
        # Check for blank "", None, and missing name in either case.  None
        # check will also return documents with no name field at all
        if coll == COLLECTIONS["images"] + ".files":
            query = {"$or": [
                {"metadata.name": None},
                {"metadata.name": ""},
            ]}
        else:
            query = {"$or": [{"name": None}, {"name": ""}]}
        count = dhm.count_records(collection=coll, query=query)
        if count > 0:
            issues_by_collection[coll] = count
            docs = dhm.run_query(query=query,
                                 collection=coll,
                                 limit=10)
            if coll == COLLECTIONS["images"] + ".files":
                # Extract name from the metadata sub-document for image.files.
                sample_issues_by_collection[coll] = [
                    {
                        "collection": coll,
                        "_id": str(doc.get("_id")),
                        "name": doc.get(
                            "metadata", {}
                        ).get("name"),
                        "ts_id": None,
                        "bt_id": None,
                    }
                    for doc in docs
                ]
            else:
                # For other collections, name is at the document root.
                sample_issues_by_collection[coll] = [
                    {
                        "collection": coll,
                        "_id": str(doc.get("_id")),
                        "name": doc.get("name"),
                        "ts_id": doc.get("ts_id"),
                        "bt_id": doc.get("bt_id"),
                    }
                    for doc in docs
                ]
            total_issues += count

    status = "OK" if total_issues == 0 else "ERRORS"
    return {
        "status": status,
        "total_issues": total_issues,
        "issues_by_collection": issues_by_collection,
        "sample_issues_by_collection": sample_issues_by_collection,
        "skipped_collections": skipped_collections,
    }


def check_integrity_unique_fields(
        collection: str,
        fields: list,
        query: dict = None,
        ):
    """Check that specified fields have non-empty, unique values.

    Checks each named field in collection (optionally filtered by query)
    for missing values and duplicates without loading documents in bulk.
    A value is missing when it is null, absent, or a string of only ASCII
    whitespace.  Duplicates are counted per repeated value, not per extra
    document.  See dhmongo.review_unique_field for how the storage layer
    performs the checks.

    Does not modify any data.

    Args:
        collection: Collection name to query.
        fields: List of field name strings to check for uniqueness.
        query: Optional query dict to filter documents, in the storage
            platform's query language.
            Defaults to None (all documents).

    Returns:
        dict with keys:

        - ``status``: "OK" or "ERRORS"
        - ``total_docs``: total number of documents checked
        - ``fields``: per-field results keyed by field name, each with:

          - ``missing_count``: int
          - ``missing_samples``: list of {"_id": ..., field: val} dicts
          - ``duplicate_count``: int
          - ``duplicate_samples``: list of {"value": ..., "count": int}
    """
    func = "check_integrity_unique_fields"
    log.info(f"{func}: checking {fields} in {collection}")
    time_unique_check = time.perf_counter()
    total_docs = dhm.estimate_record_count(collection, query)
    field_results = {}
    any_errors = False

    for field in fields:
        field_results[field] = dhm.review_unique_field(
            collection, field, query=query, sample_limit=10,
        )
        if (
                field_results[field]["missing_count"]
                or field_results[field]["duplicate_count"]):
            any_errors = True

    log.info(
        f"{func}: {collection} elapsed "
        f"{time.perf_counter() - time_unique_check:.6f}s"
    )
    return {
        "status": "ERRORS" if any_errors else "OK",
        "total_docs": total_docs,
        "fields": field_results,
    }


def check_integrity_duplicate_trades(
        collection: str = COLLECTIONS["trades"],
        bt_id: str = None,
        ts_id: str = None,
        ):
    """Check that no two stored Trades share the same ts_id and open_dt.

    Optionally restricts the check to the Trades of one bt_id or one ts_id
    (not both).  Trades are counted and compared in storage without loading
    them.  See dhmongo.review_duplicate_keys for how the storage layer
    performs the check.

    Does not modify any data.

    Returns:
        dict with keys:

        - ``status``: "OK" or "ERRORS"
        - ``total_trades``: number of Trades checked
        - ``unique_trades``: number of distinct (ts_id, open_dt) pairs
        - ``duplicate_trades``: number of extra Trades beyond the first
          for each repeated pair
        - ``duplicates``: list of (ts_id, open_dt) tuples, one for each
          extra Trade
    """
    func = "check_integrity_duplicate_trades"
    if bt_id is not None and ts_id is not None:
        log.critical(f"{func}: supports bt_id or ts_id, not both. "
                     f"ts_id={ts_id} bt_id={bt_id}")
        raise ValueError("Integrity check supports bt_id or ts_id, not "
                         f"both!  We got ts_id={ts_id} bt_id={bt_id}")
    log.info(f"{func}: checking {collection} bt_id={bt_id} ts_id={ts_id}")
    time_duplicate_check = time.perf_counter()
    query = None
    if bt_id is not None:
        query = {"bt_id": bt_id}
    elif ts_id is not None:
        query = {"ts_id": ts_id}
    review = dhm.review_duplicate_keys(
        collection, ["ts_id", "open_dt"], query=query,
    )
    duplicates = []
    for repeated in review["duplicate_keys"]:
        duplicates.extend(
            [tuple(repeated["values"])] * (repeated["count"] - 1)
        )
    for duplicate in duplicates:
        log.warning(f"Duplicate Trades found in storage: {duplicate}")

    log.info(
        f"{func}: {collection} elapsed "
        f"{time.perf_counter() - time_duplicate_check:.6f}s"
    )
    return {
        "status": "ERRORS" if duplicates else "OK",
        "total_trades": review["total_docs"],
        "unique_trades": review["unique_keys"],
        "duplicate_trades": len(duplicates),
        "duplicates": duplicates,
    }


def check_integrity_unclosed_trades(
        collection: str = COLLECTIONS["trades"],
        bt_id: str = None,
        ts_id: str = None,
        ignore: list = None,
        ):
    """Check that no stored Trade is missing its close_dt.

    Optionally restricts the check to the Trades of one bt_id or one ts_id
    (not both).  ignore is a list of strings that can appear in a Trade's
    ts_id, typically all or part of a Backtest's bt_id; Trades matching any
    of them are not flagged.  Only the unclosed Trades are retrieved from
    storage.  See dhmongo.find_unclosed_trades.

    Does not modify any data.

    Returns:
        dict with keys:

        - ``status``: "OK" or "ERRORS"
        - ``unclosed_trade_errors``: number of unclosed Trades found
        - ``unclosed_trades``: list of dicts with issue_type, ts_id,
          open_dt and close_dt
    """
    func = "check_integrity_unclosed_trades"
    if bt_id is not None and ts_id is not None:
        log.critical(f"{func}: supports bt_id or ts_id, not both. "
                     f"ts_id={ts_id} bt_id={bt_id}")
        raise ValueError("Integrity check supports bt_id or ts_id, not "
                         f"both!  We got ts_id={ts_id} bt_id={bt_id}")
    log.info(f"{func}: checking {collection} bt_id={bt_id} ts_id={ts_id} "
             f"ignore={ignore}")
    time_unclosed_check = time.perf_counter()
    records = dhm.find_unclosed_trades(
        collection, bt_id=bt_id, ts_id=ts_id, excluded_ts_id_parts=ignore,
    )
    unclosed_trades = []
    for record in records:
        issue = {"issue_type": "unclosed_trade",
                 "ts_id": record["ts_id"],
                 "open_dt": record["open_dt"],
                 "close_dt": record.get("close_dt")}
        log.warning(f"Unclosed trade found in storage: {issue}")
        unclosed_trades.append(issue)

    log.info(
        f"{func}: {collection} elapsed "
        f"{time.perf_counter() - time_unclosed_check:.6f}s"
    )
    return {
        "status": "ERRORS" if unclosed_trades else "OK",
        "unclosed_trade_errors": len(unclosed_trades),
        "unclosed_trades": unclosed_trades,
    }


def check_integrity_multiday_trades(
        collection: str = COLLECTIONS["trades"],
        bt_id: str = None,
        ts_id: str = None,
        ignore: list = None,
        ):
    """Check that no stored Trade closes after its market session ends.

    A closed Trade is invalid when its close_dt is later than the next
    market close after its open_dt for its trading_hours.  A Trade flagged
    is_open that has a close_dt is also invalid.  Optionally restricts the
    check to the Trades of one bt_id or one ts_id (not both).  ignore is a
    list of strings that can appear in a Trade's ts_id, typically all or
    part of a Backtest's bt_id; Trades matching any of them are not flagged.

    Storage reduces the Trades to their distinct openings with the latest
    close_dt of each, so only the openings that break the rule are examined
    further.  See dhmongo.review_trade_latest_closes.

    Does not modify any data.

    Returns:
        dict with keys:

        - ``status``: "OK" or "ERRORS"
        - ``invalid_multiday_trades``: number of invalid Trades found
        - ``multidays``: list of dicts with ts_id, open_dt and close_dt
    """
    func = "check_integrity_multiday_trades"
    if bt_id is not None and ts_id is not None:
        log.critical(f"{func}: supports bt_id or ts_id, not both. "
                     f"ts_id={ts_id} bt_id={bt_id}")
        raise ValueError("Integrity check supports bt_id or ts_id, not "
                         f"both!  We got ts_id={ts_id} bt_id={bt_id}")
    log.info(f"{func}: checking {collection} bt_id={bt_id} ts_id={ts_id} "
             f"ignore={ignore}")
    time_multiday_check = time.perf_counter()
    scope = {"bt_id": bt_id, "ts_id": ts_id, "excluded_ts_id_parts": ignore}

    # A Trade is only invalid if some Trade opened at the same moment closes
    # after the session end, so check each distinct opening once
    bad_openings = {}
    for opening in dhm.review_trade_latest_closes(collection, **scope):
        symbol = get_symbol_by_ticker(opening["symbol"])
        next_close = symbol.get_next_close(
            target_dt=opening["open_dt"],
            trading_hours=opening["trading_hours"],
        )
        if dt_as_dt(opening["latest_close_dt"]) > next_close:
            key = (opening["symbol"], opening["trading_hours"],
                   opening["open_dt"])
            bad_openings[key] = next_close
    openings = [{"symbol": s, "trading_hours": h, "open_dt": o}
                for s, h, o in bad_openings]
    records = dhm.find_open_trades_with_close_dt(collection, **scope)
    for record in dhm.find_trades_by_openings(
            collection, openings, **scope):
        key = (record["symbol"], record["trading_hours"],
               record["open_dt"])
        if dt_as_dt(record["close_dt"]) > bad_openings[key]:
            records.append(record)

    multidays = []
    for record in sorted(records,
                         key=lambda r: (r["ts_id"], r["open_dt"])):
        issue = {"ts_id": record["ts_id"],
                 "open_dt": record["open_dt"],
                 "close_dt": record["close_dt"]}
        log.warning(f"Unapproved multiday trade found in storage: {issue}")
        multidays.append(issue)

    log.info(
        f"{func}: {collection} elapsed "
        f"{time.perf_counter() - time_multiday_check:.6f}s"
    )
    return {
        "status": "ERRORS" if multidays else "OK",
        "invalid_multiday_trades": len(multidays),
        "multidays": multidays,
    }


def check_integrity_autoclosed_trades(
        symbol: str = "ES",
        collection: str = COLLECTIONS["trades"],
        bt_id: str = None,
        ts_id: str = None,
        ):
    """Check that early autoclosed Trades have their matching Event.

    A Trade tagged ``autoclosed`` that closes at any time other than the
    regular 15:55:00 autoclose was closed early for an Event, which must
    start 5 minutes after the Trade's close_dt.  Optionally restricts the
    check to the Trades of one bt_id or one ts_id (not both).

    Storage counts the candidate Trades per close_dt, so each distinct
    close_dt is compared against the symbol's Event start times once.  See
    dhmongo.count_autoclosed_trades_by_close_dt.

    Does not modify any data.

    Returns:
        dict with keys:

        - ``status``: "OK" or "ERRORS"
        - ``autoclosed_integrity_issues``: number of distinct close_dt
          values with no matching Event
        - ``total_autoclosed_bad_trades``: number of Trades at those
          close_dt values
        - ``autoclosed_issues``: dict of close_dt to its Trade count
    """
    func = "check_integrity_autoclosed_trades"
    if bt_id is not None and ts_id is not None:
        log.critical(f"{func}: supports bt_id or ts_id, not both. "
                     f"ts_id={ts_id} bt_id={bt_id}")
        raise ValueError("Integrity check supports bt_id or ts_id, not "
                         f"both!  We got ts_id={ts_id} bt_id={bt_id}")
    log.info(f"{func}: checking {symbol} {collection} bt_id={bt_id} "
             f"ts_id={ts_id}")
    time_autoclosed_check = time.perf_counter()
    close_dt_counts = dhm.count_autoclosed_trades_by_close_dt(
        collection, symbol=symbol, bt_id=bt_id, ts_id=ts_id,
    )

    autoclosed_issues = {}
    if close_dt_counts:
        event_start_times = {
            event.start_dt for event in get_events(symbol=symbol)
        }
        for close_dt, count in close_dt_counts.items():
            expected_start = dt_as_str(
                dt_as_dt(close_dt) + timedelta(minutes=5)
            )
            if expected_start not in event_start_times:
                autoclosed_issues[close_dt] = count
                log.warning(
                    f"Autoclosed trade integrity issue: "
                    f"close_dt={close_dt}, expected event at "
                    f"{expected_start} not found")

    log.info(
        f"{func}: {collection} elapsed "
        f"{time.perf_counter() - time_autoclosed_check:.6f}s"
    )
    return {
        "status": "ERRORS" if autoclosed_issues else "OK",
        "autoclosed_integrity_issues": len(autoclosed_issues),
        "total_autoclosed_bad_trades": sum(autoclosed_issues.values()),
        "autoclosed_issues": autoclosed_issues,
    }


def check_integrity_orphaned_images(reference_map: dict):
    """Find stored images not referenced by any parent document.

    Uses COLLECTIONS["images"] / GridFS internally.  The calling
    code supplies the reference_map because dhtrader does not know
    about AnalyzeBacktestResult or RefreshCycleResult collections.

    Uses an aggregation pipeline ($unwind + $group) on each field
    path to collect referenced image_ids.  This avoids MongoDB's
    16 MB result-document cap that applies to distinct(), while
    still leveraging multikey indexes on image_ids fields.

    Args:
        reference_map: Dict mapping collection names to lists of
            dotted field paths that contain image_id references.
            Example::

                {
                    "analyze_backtest_results": [
                        "image_ids",
                        "plans.image_ids",
                    ],
                }

    Returns:
        dict: Results with keys status, total_images,
            orphaned_count, and orphaned_samples.
    """
    func = "check_integrity_orphaned_images"
    log.info(f"{func}: starting orphaned image check")
    time_orphaned_image_check = time.perf_counter()

    # Collect all stored image_ids from GridFS metadata.
    bucket = COLLECTIONS["images"]
    files_coll = dhm.db[f"{bucket}.files"]
    all_image_docs = list(files_coll.find({}))
    all_image_ids = {
        doc.get("metadata", {}).get("image_id")
        for doc in all_image_docs
        if doc.get("metadata", {}).get("image_id") is not None
    }
    total_images = len(all_image_ids)

    # Use an aggregation pipeline per field path instead of distinct()
    # to avoid MongoDB's 16 MB result-document cap on distinct().
    # $unwind + $group streams results through a cursor with no size
    # limit while still deduplicating automatically.  Multikey indexes
    # on image_ids fields are still used by the $unwind stage.
    referenced_ids: set = set()
    for coll, field_paths in reference_map.items():
        for field_path in field_paths:
            pipeline = [
                {"$unwind": f"${field_path}"},
                {"$group": {"_id": f"${field_path}"}},
            ]
            values = dhm.db[coll].aggregate(pipeline)
            referenced_ids.update(
                doc["_id"]
                for doc in values
                if doc["_id"] is not None
            )

    # Any stored image_id not referenced by a parent is an orphan.
    orphaned = sorted(all_image_ids - referenced_ids)
    orphaned_count = len(orphaned)

    if orphaned_count > 0:
        log.error(
            f"{func}: {orphaned_count} orphaned image(s) found "
            f"out of {total_images} total"
        )

    elapsed_orphaned_image_check = (
        time.perf_counter() - time_orphaned_image_check
    )
    log.info(
        f"{func}: completed in {elapsed_orphaned_image_check:.6f}s; "
        f"total={total_images} orphaned={orphaned_count}"
    )

    status = "OK" if orphaned_count == 0 else "ERRORS"
    return {
        "status": status,
        "total_images": total_images,
        "orphaned_count": orphaned_count,
        "orphaned_samples": orphaned[:10],
    }


##############################################################################
# Trades
def reconstruct_trade(t):
    """Takes a dictionary and builds a Trade() object from it.

    Primarily used by other functions to convert results retrieved from
    storage.
    """
    _require_stored_id(
        t, "uniq_id", "Trade", function_name="reconstruct_trade",
    )
    _require_stored_id(
        t, "trade_id", "Trade", function_name="reconstruct_trade",
    )
    close_dt = t["close_dt"]
    # Trade() expects a close_dt during initialization; rebuild unclosed
    # trades using open_dt first, then restore unclosed state.
    init_close_dt = close_dt if close_dt is not None else t["open_dt"]
    result = Trade(open_dt=t["open_dt"],
                   direction=t["direction"],
                   timeframe=t["timeframe"],
                   trading_hours=t["trading_hours"],
                   entry_price=t["entry_price"],
                   close_dt=init_close_dt,
                   created_dt=t["created_dt"],
                   open_epoch=t["open_epoch"],
                   high_price=t["high_price"],
                   low_price=t["low_price"],
                   exit_price=t["exit_price"],
                   stop_target=t["stop_target"],
                   prof_target=t["prof_target"],
                   stop_ticks=t["stop_ticks"],
                   prof_ticks=t["prof_ticks"],
                   offset_ticks=t["offset_ticks"],
                   symbol=t["symbol"],
                   is_open=t["is_open"],
                   profitable=t["profitable"],
                   name=t["name"],
                   version=t["version"],
                   ts_id=t["ts_id"],
                   bt_id=t["bt_id"],
                   trade_id=t["trade_id"],
                   uniq_id=t["uniq_id"],
                   tags=t["tags"],
                   )
    if close_dt is None:
        result.close_dt = None
        result.close_date = None
        result.close_time = None
        result.is_open = True

    return result


def get_all_trades(collection: str = COLLECTIONS["trades"],
                   limit=0,
                   show_progress: bool = False,
                   ):
    """Get <limit> (default 0 == all) stored trades and return as a list."""
    result = []
    r = dhm.get_all_records_by_collection(collection=collection,
                                          limit=limit,
                                          show_progress=show_progress)
    total = len(r)
    pbar = start_progbar(show_progress, total,
                         "Trade objects built")
    for i, t in enumerate(r, start=1):
        result.append(reconstruct_trade(t))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def get_trades_by_field(field: str,
                        values,
                        collection: str = COLLECTIONS["trades"],
                        limit=0,
                        show_progress: bool = False,
                        *,
                        start_dt=None,
                        end_dt=None,
                        count_only: bool = False,
                        ):
    """Returns Trade() objects matching the field and values provided.

    If values is a list, return trades matching any value in the list.
    Default limit=0 returns all objects, or set to return only top X.
    Optional start_dt/end_dt restrict when trades opened, including both
    dates. Leave these unset to retrieve the full trade history.
    Set count_only=True to return the number of Trades the same call would
    return (an int, honoring limit) from a database count, without loading
    or building any Trade objects.
    """
    # Retrieve trades from storage
    log.info(f"Retrieving trades by {field}={values}, "
             f"limit={limit}, start_dt={start_dt}, end_dt={end_dt}, "
             f"count_only={count_only}")
    result = []
    date_bounds = {}
    if start_dt is not None:
        date_bounds["start_dt"] = start_dt
    if end_dt is not None:
        date_bounds["end_dt"] = end_dt
    if count_only:
        count = dhm.get_trades_by_field(field=field,
                                        values=values,
                                        collection=collection,
                                        limit=limit,
                                        count_only=True,
                                        **date_bounds,
                                        )
        log.info(f"Returning count of {count} trades")
        return count
    r = dhm.get_trades_by_field(field=field,
                                values=values,
                                collection=collection,
                                limit=limit,
                                show_progress=show_progress,
                                **date_bounds,
                                )
    log.info(f"Retrieved {len(r)} trade records")

    # Reconstruct Trade objects
    log.info("Building Trade objects")
    total = len(r)
    pbar = start_progbar(show_progress, total,
                         "Trade objects built")
    for i, t in enumerate(r, start=1):
        result.append(reconstruct_trade(t))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info(f"Returning {len(result)} Trade objects")

    return result


def store_trades(trades: list,
                 collection: str = COLLECTIONS["trades"],
                 ):
    """Store one or more Trade() objects in central storage."""
    # Convert Trade objects to dictionaries for storage
    log.info(f"Preparing {len(trades)} trades to store by converting to dicts")
    working_trades = []
    for t in trades:
        if t.trade_id is None or str(t.trade_id).strip() == "":
            raise ValueError(
                f"Cannot store Trade with empty trade_id {t.trade_id}. "
                "trade_id must be a non-empty string."
            )
        working_trades.append(t.to_clean_dict())

    # Store in database
    log.info(f"Writing {len(working_trades)} trades to "
             f"collection={collection}")
    result = dhm.store_trades(trades=working_trades,
                              collection=collection)
    log.info("Storage complete, returning result")

    return result


def review_trades(symbol: str = "ES",
                  collection: str = COLLECTIONS["trades"],
                  bt_id: str = None,
                  ts_id: str = None,
                  include_epochs: bool = False,
                  check_integrity: bool = False,
                  show_progress: bool = False,
                  orphan_ok: list = None,
                  list_issues: bool = False,
                  out_path: str = None,
                  out_file: str = "backtests_integrity_results.json",
                  pretty: bool = False,
                  ):
    """Provide aggregate summary data about trades in central storage.

    Optionally filters by bt_id and/or ts_id.  Earliest and latest dates
    are returned as strings; include_epochs can also provide them as epochs.

    pretty=True returns in a print friendly, multiline, indended string
    format.
    """
    if orphan_ok is None:
        orphan_ok = []
    review = dhm.review_trades(symbol=symbol,
                               collection=collection,
                               bt_id=bt_id,
                               ts_id=ts_id,
                               )
    for t in review:
        t["earliest"] = dt_as_str(dt_from_epoch(t["earliest_epoch"]))
        t["latest"] = dt_as_str(dt_from_epoch(t["latest_epoch"]))
        if not include_epochs:
            t.pop("earliest_epoch")
            t.pop("latest_epoch")

    if check_integrity:
        log_say("Checking integrity for all Backtests in storage")
        time_full = OperationTimer(
            name="backtests_integrity check full run timer")

        # Get all TradeSeries in storage to check for orphaned test objects
        if bt_id is None and ts_id is None:
            all_ts = get_all_tradeseries()
        elif bt_id is not None and ts_id is None:
            all_ts = get_tradeseries_by_field(field="bt_id",
                                              value=bt_id,
                                              include_trades=False)
        elif bt_id is None and ts_id is not None:
            all_ts = get_tradeseries_by_field(field="ts_id",
                                              value=ts_id,
                                              include_trades=False)
        else:
            raise ValueError("Integrity check supports bt_id or ts_id, not "
                             f"both!  We got ts_id={ts_id} bt_id={bt_id}")

        # Get Trades directly from storage for integrity checks
        if bt_id is None and ts_id is None:
            all_trades = get_all_trades()
        elif bt_id is not None and ts_id is None:
            all_trades = get_trades_by_field(field="bt_id",
                                             values=bt_id)
        elif bt_id is None and ts_id is not None:
            all_trades = get_trades_by_field(field="ts_id",
                                             values=ts_id)
        else:
            raise ValueError("Integrity check supports bt_id or ts_id, not "
                             f"both!  We got ts_id={ts_id} bt_id={bt_id}")
        orphaned_test_objects = []

        def contains_test_marker(value):
            """Check for substrings only used in unit test objects."""
            if value is None:
                return False
            check = str(value)
            return "DELETEME" in check or "TEST" in check

        def append_orphaned(object_type, name, this_ts_id, this_bt_id, ignore):
            """Detect and flag any orphaned test objects."""
            # Toss any None fields, they just add complexity and won't match
            check_against = [
                s for s in [name, this_ts_id, this_bt_id] if s is not None
                ]
            # Do nothing if any fields match an ignore string
            for i in ignore:
                for s in check_against:
                    if i in s:
                        return False
            # Check remaining fields for test markers, flagging orphan if found
            for s in check_against:
                if contains_test_marker(s):
                    orphaned_test_objects.append({
                        "issue_type": "orphaned_test_objects",
                        "object_type": object_type,
                        "name": name,
                        "ts_id": this_ts_id,
                        "bt_id": this_bt_id,
                        })
                return True
            return False

        # Check backtests for orphaned test objects
        if bt_id is None:
            all_backtests = get_all_backtests()
        else:
            all_backtests = get_backtests_by_field(field="bt_id",
                                                   value=bt_id)
        for b in all_backtests:
            append_orphaned(object_type="backtest",
                            name=b.get("name"),
                            this_ts_id=None,
                            this_bt_id=b.get("bt_id"),
                            ignore=orphan_ok)

        # Start a progress bar for TradeSeries orphan checks
        bar_total = len(all_ts)
        pbar = start_progbar(show_progress, bar_total,
                             "TradeSeries checked")

        # Loop through all TradeSeries, checking orphaned test objects only
        for i, x in enumerate(all_ts):
            log.info("Checking stored TradeSeries integrity "
                     f"for ts_id={x.ts_id}")
            update_progbar(pbar, i, bar_total)
            append_orphaned(object_type="tradeseries",
                            name=x.name,
                            this_ts_id=x.ts_id,
                            this_bt_id=x.bt_id,
                            ignore=orphan_ok)

        finish_progbar(pbar)

        # Start a progress bar for Trade integrity checks
        bar_total = len(all_trades)
        pbar = start_progbar(show_progress, bar_total,
                             "Trades checked")

        # Loop through Trades for orphan integrity checks
        for i, t in enumerate(all_trades):
            update_progbar(pbar, i, bar_total)
            append_orphaned(object_type="trade",
                            name=t.name,
                            this_ts_id=t.ts_id,
                            this_bt_id=t.bt_id,
                            ignore=orphan_ok)
        finish_progbar(pbar)

        # Output findings
        status = "OK"
        issues = []
        if len(orphaned_test_objects) > 0:
            status = "ERRORS"
            issues.append(
                f"{len(orphaned_test_objects)} orphaned_test_objects "
                "errors found"
            )
        if len(issues) == 0:
            issues = None
        integrity = {"status": status,
                     "issues": issues,
                     "orphaned_test_objects_errors": len(
                         orphaned_test_objects),
                     }
        if list_issues:
            integrity["orphaned_test_objects"] = orphaned_test_objects
        time_full.stop()
        print(time_full.summary())
    else:
        integrity = {"status": "integrity checks were not run"}

    result = {"integrity": integrity, "review": review}
    if out_path is not None:
        # Write result and any issues found to disk
        filename = Path(out_path) / out_file
        blob = deepcopy(result)
        # Add issue details for disk output if not already included
        if not list_issues:
            blob["integrity"]["orphaned_test_objects"] = (
                orphaned_test_objects)
        with open(filename, "w") as f:
            f.write(json.dumps(blob))
        log_say(f"Wrote integrity results and issues to {filename}")

    if pretty:
        return json.dumps(result,
                          indent=4,
                          )
    else:
        return result


def delete_trades_by_field(symbol: str,
                           field: str,
                           value,
                           collection: str = COLLECTIONS["trades"],
                           ):
    """Delete all trade records with 'field' matching 'value'.

    Typically used to delete by name, ts_id, or bt_id fields.

    Example to delete all trade records with name=="DELETEME":
    delete_trades_by_field(symbol="ES", field="name",
    value="DELETEME")
    """
    result = dhm.delete_trades_by_field(symbol=symbol,
                                        collection=collection,
                                        field=field,
                                        value=value,
                                        )

    return result


def delete_trades(trades: list,
                  collection: str = COLLECTIONS["trades"],
                  ):
    """Delete Trade objects from central storage by open_dt, ts_id, and symbol.
    """
    # Extract identifying fields from Trade objects
    query_dicts = []
    for t in trades:
        query_dicts.append({
            "open_dt": t.open_dt,
            "ts_id": t.ts_id,
            "symbol": t.symbol.ticker,
        })

    result = dhm.delete_trades(trades=query_dicts,
                               collection=collection)

    return result


##############################################################################
# TradeSeries
def reconstruct_tradeseries(ts):
    """Takes a dictionary and builds a TradeSeries() object from it.

    Primarily used by other functions to convert results retrieved from
    storage.
    """
    _require_stored_id(
        ts, "ts_id", "TradeSeries",
        function_name="reconstruct_tradeseries",
    )
    return TradeSeries(start_dt=ts["start_dt"],
                       end_dt=ts["end_dt"],
                       timeframe=ts["timeframe"],
                       trading_hours=ts["trading_hours"],
                       symbol=ts["symbol"],
                       name=ts["name"],
                       params_str=ts["params_str"],
                       ts_id=ts["ts_id"],
                       bt_id=ts["bt_id"],
                       trades=[],
                       tags=ts["tags"],
                       )


def get_all_tradeseries(collection: str = COLLECTIONS["tradeseries"],
                        limit=0,
                        show_progress: bool = False,
                        ):
    """Get <limit> (default 0 == all) stored tradeseries returned as a list."""
    result = []
    r = dhm.get_all_records_by_collection(collection=collection,
                                          limit=limit,
                                          show_progress=show_progress)
    total = len(r)
    pbar = start_progbar(show_progress, total,
                         "TradeSeries objects built")
    for i, t in enumerate(r, start=1):
        result.append(reconstruct_tradeseries(t))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def get_tradeseries_by_field(field: str,
                             value,
                             collection: str = COLLECTIONS["tradeseries"],
                             collection_trades: str = COLLECTIONS["trades"],
                             limit=0,
                             include_trades: bool = True,
                             show_progress: bool = False,
                             *,
                             trade_series_ids=None,
                             start_dt=None,
                             end_dt=None,
                             ):
    """Return TradeSeries matching the field and value provided.

    Set include_trades=True to also load the trades for each series.
    Optional trade_series_ids restricts the result to those stored IDs.
    An empty or omitted list does not restrict results.
    Optional start_dt/end_dt restrict when those trades opened, including
    both dates. The TradeSeries attributes keep their stored date range.
    """
    # Retrieve TradeSeries from storage
    log.info(f"Retrieving TradeSeries by {field}={value} with limit={limit} "
             f"and include_trades={include_trades}")
    result = []
    r = dhm.get_tradeseries_by_field(field=field,
                                     value=value,
                                     collection=collection,
                                     limit=limit,
                                     show_progress=show_progress,
                                     **(
                                         {"trade_series_ids":
                                          trade_series_ids}
                                         if trade_series_ids else {}
                                     ),
                                     )
    log.info(f"Retrieved {len(r)} TradeSeries records")

    # Reconstruct TradeSeries objects and optionally load trades
    log.info("Building TradeSeries objects and optionally loading trades")
    total = len(r)
    date_bounds = {}
    if start_dt is not None:
        date_bounds["start_dt"] = start_dt
    if end_dt is not None:
        date_bounds["end_dt"] = end_dt
    pbar = start_progbar(show_progress, total,
                         "TradeSeries objects built")
    for i, t in enumerate(r, start=1):
        ts = reconstruct_tradeseries(t)
        if include_trades:
            log.info(f"Loading trades for ts_id={ts.ts_id}")
            ts.trades = get_trades_by_field(field="ts_id",
                                            values=ts.ts_id,
                                            collection=collection_trades,
                                            **date_bounds,
                                            )
            ts.sort_trades()
        result.append(ts)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info(f"Finished reconstruction, returning {len(result)} "
             f"TradeSeries")

    return result


def store_tradeseries(series: list,
                      collection: str = COLLECTIONS["tradeseries"],
                      include_trades: bool = False,
                      ):
    """Store a list of TradeSeries() objects in central storage.

    Args:
        series: List of TradeSeries objects to store
        collection: MongoDB collection name for tradeseries
        include_trades: If True, also stores all trades from each tradeseries

    Returns:
        List of storage results, with trades_result if include_trades=True
    """
    # Store TradeSeries in database
    log.info(f"Storing {len(series)} TradeSeries in collection={collection} "
             f"include_trades={include_trades}")
    result = []
    for ts in series:
        ts_result = dhm.store_tradeseries(ts.to_clean_dict(),
                                          collection=collection,
                                          )
        ts_result["ts_id"] = ts.ts_id

        # Optionally store trades from this tradeseries
        if include_trades and len(ts.trades) > 0:
            log.info(f"include_trades=True, storing {len(ts.trades)} trades "
                     f"from ts_id={ts.ts_id}")
            trades_result = store_trades(trades=ts.trades)
            ts_result["trades_result"] = trades_result
        elif include_trades:
            log.info(f"include_trades=True but ts_id={ts.ts_id} has no "
                     "trades to store")
            ts_result["trades_result"] = []

        result.append(ts_result)

    log.info(f"Storage complete, {len(result)} records written")

    return result


def review_tradeseries(symbol: str = "ES",
                       collection: str = COLLECTIONS["tradeseries"],
                       bt_id: str = None,
                       include_trades: bool = False,
                       pretty: bool = False,
                       check_integrity: bool = False,
                       ):
    """Provide aggregate summary data about tradeseries in central storage.

    Optionally filters by bt_id.  Earliest start_dt and latest end_dt
    are returned as strings.  pretty=True returns a formatted string.
    Integrity checks include all stored Trades, even outside series dates.
    """
    if check_integrity:
        if bt_id is None:
            print("Fetching all TradeSeries from storage")
            all_ts = get_all_tradeseries()
        else:
            print(f"Fetching all TradeSeries for {bt_id} from storage")
            all_ts = get_tradeseries_by_field(field="bt_id",
                                              value=bt_id,
                                              include_trades=False)
        print("Loading all Trades into TradeSeries and checking for issues")
        bar_total = len(all_ts)
        bar = None
        if bar_total > 0:
            bar = ProgBar(total=bar_total,
                          desc="checked")
        # Loop through all TradeSeries/Trades, noting any issues found
        trade_overlaps = []
        for i, ts in enumerate(all_ts):
            ts.load_trades(start_dt=None, end_dt=None)
            last_trade = None
            last_close_tf = None
            for t in ts.trades:
                # Capture the parent timeframe bars that we open and close in
                open_tf = this_candle_start(dt=t.open_dt,
                                            timeframe=ts.timeframe)
                close_tf = this_candle_start(dt=t.close_dt,
                                             timeframe=ts.timeframe)
                if last_trade is not None:
                    # Check if we opened in the same timeframe bar as the
                    # prior Trade closed in (not expected)
                    if open_tf == last_close_tf:
                        issue = {"issue_type": "Trade timeframe bar overlap",
                                 "ts_id": ts.ts_id,
                                 "timeframe": ts.timeframe,
                                 "trade_open": str(t.open_dt),
                                 "trade_open_tf": str(open_tf),
                                 "prev_trade_open": str(last_trade.open_dt),
                                 "prev_trade_close": str(last_trade.close_dt),
                                 "prev_trade_close_tf": str(last_close_tf),
                                 }
                        trade_overlaps.append(issue)
                # Config last vars with current values for next Trade in loop
                last_trade = t
                last_close_tf = close_tf
            if bar is not None:
                bar.update(i + 1)
            # Reclaim memory
            ts.trades.clear()
        if bar is not None:
            bar.finish()
        # Finalize integrity status
        if len(trade_overlaps) > 0:
            status = "ERRORS"
            issues = {"trade_overlaps": trade_overlaps}
        else:
            status = "OK"
            issues = None
        integrity = {"status": status, "issues": issues}
    else:
        integrity = {"status": None, "issues": None}
    # Standard review shows key details of TradeSeries and optionally Trades
    review = dhm.review_tradeseries(symbol=symbol,
                                    collection=collection,
                                    bt_id=bt_id,
                                    )
    if include_trades:
        for ts in review:
            ts["trades"] = review_trades(symbol=symbol,
                                         bt_id=ts["_id"]["bt_id"],
                                         )
    result = {"integrity": integrity, "review": review}
    if pretty:
        result = json.dumps(result,
                            indent=4,
                            )
    return result


def delete_tradeseries_by_field(symbol: str,
                                field: str,
                                value,
                                collection: str = COLLECTIONS["tradeseries"],
                                coll_trades=COLLECTIONS["trades"],
                                include_trades: bool = False,
                                ):
    """Delete all tradeseries records with 'field' matching 'value'.

    Typically used to delete by ts_id or bt_id fields.
    """
    result = {}
    result["tradeseries"] = dhm.delete_tradeseries_by_field(
            symbol=symbol,
            collection=collection,
            field=field,
            value=value,
            )
    if include_trades:
        result["trades"] = delete_trades_by_field(symbol=symbol,
                                                  field=field,
                                                  value=value,
                                                  collection=coll_trades,
                                                  )

    return result


def delete_tradeseries(tradeseries: list,
                       collection: str = COLLECTIONS["tradeseries"],
                       ):
    """Delete TradeSeries objects from central storage using ts_id.
    """
    # Extract ts_id from TradeSeries objects
    ts_ids = []
    for ts in tradeseries:
        ts_ids.append(ts.ts_id)

    result = dhm.delete_tradeseries(ts_ids=ts_ids,
                                    collection=collection)

    return result


##############################################################################
# Backtests
def get_all_backtests(collection: str = COLLECTIONS["backtests"],
                      limit=0,
                      show_progress: bool = False,
                      ):
    """Return stored backtests as a list of dicts.

    limit defaults to 0 which returns all records.  Because Backtest() is
    meant to be subclassed, dicts are returned so subclass implementations
    can convert them into their specific object types as needed.
    """
    backtest_documents = dhm.get_all_records_by_collection(
        collection=collection, limit=limit, show_progress=show_progress,
    )
    for backtest_document in backtest_documents:
        _require_stored_id(
            backtest_document, "bt_id", "Backtest",
            function_name="get_all_backtests",
        )
    return backtest_documents


def get_backtests_by_field(field: str,
                           value,
                           collection: str = COLLECTIONS["backtests"],
                           limit=0,
                           show_progress: bool = False,
                           ):
    """Return a list of Backtest dicts matching the given field=value.

    Because Backtest() is meant to be subclassed, dicts are returned so
    subclass implementations can convert them into their specific object
    types as needed.
    """
    result = dhm.get_backtests_by_field(field=field,
                                        value=value,
                                        collection=collection,
                                        limit=limit,
                                        show_progress=show_progress,
                                        )
    for backtest_document in result:
        _require_stored_id(
            backtest_document, "bt_id", "Backtest",
            function_name="get_backtests_by_field",
        )

    return result


def store_backtests(backtests: list,
                    collection: str = COLLECTIONS["backtests"],
                    ):
    """Store one or more Backtest() objects in central storage.

    Only the Backtest documents are written; their TradeSeries and Trades are
    stored with store_tradeseries() and store_trades().  This allows partial
    serialization of large objects to avoid memory usage spikes during storage
    operations due to all objects being included in a every storage operation.

    Args:
        backtests: List of Backtest objects to store
        collection: MongoDB collection name for backtests

    Returns:
        List of storage results, one per Backtest, each including its bt_id
    """
    log.info(f"Storing {len(backtests)} Backtests in "
             f"collection={collection}")

    result = []
    for bt in backtests:
        bt_result = dhm.store_backtest(bt.to_clean_dict(),
                                       collection=collection,
                                       )
        bt_result["bt_id"] = bt.bt_id
        result.append(bt_result)

    log.info(f"Storage complete, {len(result)} backtests written")

    return result


def review_backtests(symbol: str = "ES",
                     collection: str = COLLECTIONS["backtests"],
                     include_tradeseries: bool = False,
                     include_trades: bool = False,
                     pretty: bool = False,
                     ):
    """Provides aggregate summary data about backtests in central storage."""
    review = dhm.review_backtests(symbol=symbol,
                                  collection=collection,
                                  )
    if include_tradeseries:
        for bt in review:
            bt["tradeseries"] = review_tradeseries(
                    symbol=symbol,
                    bt_id=bt["_id"]["bt_id"],
                    include_trades=include_trades,
                    )
    if pretty:
        return json.dumps(review,
                          indent=4,
                          )
    else:
        return review


def delete_backtests_by_field(symbol: str,
                              field: str,
                              value,
                              collection: str = COLLECTIONS["backtests"],
                              coll_tradeseries: str = (
                                  COLLECTIONS["tradeseries"]),
                              coll_trades: str = COLLECTIONS["trades"],
                              include_tradeseries: bool = False,
                              include_trades: bool = False,
                              ):
    """Delete all backtests records with 'field' matching 'value'.

    Typically used to delete by bt_id field.
    """
    result = {}
    result["backtests"] = dhm.delete_backtests_by_field(
            symbol=symbol,
            collection=collection,
            field=field,
            value=value,
            )
    if include_tradeseries:
        result["tradeseries"] = delete_tradeseries_by_field(
                symbol=symbol,
                field=field,
                value=value,
                collection=coll_tradeseries,
                coll_trades=coll_trades,
                include_trades=include_trades,
                )

    return result


def delete_backtests(backtests: list,
                     collection: str = COLLECTIONS["backtests"],
                     ):
    """Delete Backtest objects from central storage using bt_id.
    """
    # Extract bt_id from Backtest objects
    bt_ids = []
    for bt in backtests:
        bt_ids.append(bt.bt_id)

    result = dhm.delete_backtests(bt_ids=bt_ids,
                                  collection=collection)

    return result


##############################################################################
# TradePlans
_TRADEPLAN_CTOR_KEYS = frozenset({
    "contracts", "con_fee", "tp_id", "name", "id_slug", "tags",
    "cfg_label",
    "profit_perc", "start_dt", "end_dt", "drawdown_open",
    "drawdown_limit", "notes", "thresholds", "tradeseries",
    "trade_configurations",
    "how_gl_heatmap_viz", "weekly_price_overlay_visuals",
    "created_dt", "created_epoch", "uniq_id",
})


class TradePlanReconstructionError(ValueError):
    """Raised when a stored TradePlan cannot be reconstructed safely."""

    def __init__(self,
                 tp_id,
                 ts_id,
                 missing_trade_ids: list,
                 expected_trade_ids: list,
                 found_trade_ids: list,
                 ):
        self.tp_id = tp_id
        self.ts_id = ts_id
        self.missing_trade_ids = list(missing_trade_ids)
        self.expected_trade_ids = list(expected_trade_ids)
        self.found_trade_ids = list(found_trade_ids)
        message = (
            "TradePlan reconstruction failed due to missing trade_ids: "
            f"tp_id={tp_id!r}, ts_id={ts_id!r}, "
            f"missing_count={len(self.missing_trade_ids)}, "
            f"expected_count={len(self.expected_trade_ids)}, "
            f"found_count={len(self.found_trade_ids)}"
        )
        super().__init__(message)

    def to_dict(self) -> dict:
        """Return a JSON-serializable representation of this error."""
        return {
            "error_type": "tradeplan_reconstruction_error",
            "tp_id": self.tp_id,
            "ts_id": self.ts_id,
            "missing_trade_ids": list(self.missing_trade_ids),
            "expected_trade_count": len(self.expected_trade_ids),
            "found_trade_count": len(self.found_trade_ids),
        }


def reconstruct_tradeplan(tp,
                          collection_trades: str = COLLECTIONS["trades"]):
    """Take a dictionary and build a TradePlan object from it.

    Reconstructs using constructor fields first, then reattaches any
    remaining stored keys via setattr to preserve post-init state.
    """
    _require_stored_id(
        tp, "tp_id", "TradePlan", function_name="reconstruct_tradeplan",
    )
    _require_stored_id(
        tp, "uniq_id", "TradePlan", function_name="reconstruct_tradeplan",
    )
    raw_ts = tp.get("tradeseries")
    ts = None
    if isinstance(raw_ts, dict):
        ts = reconstruct_tradeseries(raw_ts)

    trade_ids = tp.get("trade_ids", [])
    if trade_ids is None:
        trade_ids = []
    if not isinstance(trade_ids, list):
        raise TypeError("TradePlan trade_ids must be a list when provided")
    for trade_id in trade_ids:
        if not isinstance(trade_id, str) or not trade_id:
            raise TypeError(
                "TradePlan trade_ids entries must be non-empty strings"
            )

    if ts is not None:
        ts.trades = get_trades_by_field(
            field="trade_id",
            values=trade_ids,
            collection=collection_trades,
        )
        ts.sort_trades()

        found_trade_ids = {
            t.trade_id for t in ts.trades
            if getattr(t, "trade_id", None)
        }
        missing_trade_ids = []
        missing_seen = set()
        for trade_id in trade_ids:
            if (trade_id not in found_trade_ids
                    and trade_id not in missing_seen):
                missing_seen.add(trade_id)
                missing_trade_ids.append(trade_id)
        if missing_trade_ids:
            tp_id = tp.get("tp_id")
            ts_id = ts.ts_id
            log.critical(
                "reconstruct_tradeplan: missing trade_ids prevent "
                f"safe reconstruction tp_id={tp_id!r} ts_id={ts_id!r} "
                f"missing={missing_trade_ids!r}"
            )
            raise TradePlanReconstructionError(
                tp_id=tp_id,
                ts_id=ts_id,
                missing_trade_ids=missing_trade_ids,
                expected_trade_ids=list(trade_ids),
                found_trade_ids=sorted(found_trade_ids),
            )

    obj = TradePlan(
        contracts=tp["contracts"],
        con_fee=tp.get("con_fee", 0.0),
        tp_id=tp.get("tp_id"),
        name=tp.get("name"),
        id_slug=tp.get("id_slug"),
        tags=tp.get("tags"),
        cfg_label=tp.get("cfg_label"),
        profit_perc=tp.get("profit_perc", 100),
        start_dt=tp.get("start_dt"),
        end_dt=tp.get("end_dt"),
        drawdown_open=tp.get("drawdown_open"),
        drawdown_limit=tp.get("drawdown_limit"),
        notes=tp.get("notes"),
        thresholds=tp.get("thresholds"),
        tradeseries=ts,
        trade_configurations=tp.get("trade_configurations"),
        how_gl_heatmap_viz=tp.get("how_gl_heatmap_viz"),
        weekly_price_overlay_visuals=tp.get(
            "weekly_price_overlay_visuals"
        ),
        created_dt=tp.get("created_dt"),
        created_epoch=tp.get("created_epoch"),
        uniq_id=tp.get("uniq_id"),
    )

    for k, v in tp.items():
        if k not in _TRADEPLAN_CTOR_KEYS and k not in {"_id", "trade_ids"}:
            setattr(obj, k, v)

    return obj


def get_all_tradeplans(collection: str = COLLECTIONS["tradeplans"],
                       collection_trades: str = COLLECTIONS["trades"],
                       limit=0,
                       as_dict: bool = False,
                       show_progress: bool = False,
                       ):
    """Get stored tradeplans as TradePlan objects or raw dicts."""
    r = dhm.get_all_records_by_collection(collection=collection,
                                          limit=limit,
                                          show_progress=show_progress)
    if as_dict:
        return r

    total = len(r)
    pbar = start_progbar(show_progress, total,
                         "TradePlan objects built")
    result = []
    for i, t in enumerate(r, start=1):
        result.append(reconstruct_tradeplan(
            t,
            collection_trades=collection_trades,
        ))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def get_tradeplans_by_field(field: str,
                            value,
                            collection: str = COLLECTIONS["tradeplans"],
                            collection_trades: str = COLLECTIONS["trades"],
                            as_dict: bool = False,
                            limit=0,
                            show_progress: bool = False,
                            ):
    """Return TradePlan objects or dicts matching given field=value."""
    r = dhm.get_tradeplans_by_field(field=field,
                                    value=value,
                                    collection=collection,
                                    limit=limit,
                                    show_progress=show_progress,
                                    )
    if as_dict:
        return r

    total = len(r)
    pbar = start_progbar(show_progress, total,
                         "TradePlan objects built")
    result = []
    for i, t in enumerate(r, start=1):
        result.append(reconstruct_tradeplan(
            t,
            collection_trades=collection_trades,
        ))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def store_tradeplans(tradeplans: list,
                     collection: str = COLLECTIONS["tradeplans"],
                     ):
    """Store a list of TradePlan objects in central storage."""
    for tp in tradeplans:
        if not tp.name:
            raise ValueError(
                "TradePlan.name must not be None or empty "
                f"string before storing: tp_id={tp.tp_id!r} name={tp.name!r}"
            )
        if not tp.id_slug:
            raise ValueError(
                "TradePlan.id_slug must not be None or empty "
                f"string before storing: tp_id={tp.tp_id!r} "
                f"id_slug={tp.id_slug!r}"
            )
        if not tp.cfg_label:
            raise ValueError(
                "TradePlan.cfg_label must not be None or empty "
                f"string before storing: tp_id={tp.tp_id!r} "
                f"cfg_label={tp.cfg_label!r}"
            )
        if not tp.trade_configurations:
            raise ValueError(
                "TradePlan.trade_configurations must not be empty "
                f"before storing: tp_id={tp.tp_id!r}"
            )
    result = []
    for tp in tradeplans:
        tp_result = dhm.store_tradeplan(tp.to_clean_dict(),
                                        collection=collection,
                                        )
        tp_result["tp_id"] = tp.tp_id
        result.append(tp_result)

    return result


def delete_tradeplans_by_field(field: str,
                               value,
                               collection: str = COLLECTIONS["tradeplans"],
                               ):
    """Delete all tradeplan records with 'field' matching 'value'."""
    result = dhm.delete_tradeplans_by_field(field=field,
                                            value=value,
                                            collection=collection,
                                            )

    return result


def delete_tradeplans(tradeplans: list,
                      collection: str = COLLECTIONS["tradeplans"],
                      ):
    """Delete TradePlan objects from central storage using tp_id."""
    tp_ids = [tp.tp_id for tp in tradeplans]
    result = dhm.delete_tradeplans(tp_ids=tp_ids,
                                   collection=collection,
                                   )

    return result


##############################################################################
# Indicators
def list_indicators(meta_collection: str = COLLECTIONS["ind_meta"]):
    """Return a simple list of indicators in storage."""
    result = dhm.list_indicators(meta_collection=meta_collection)

    return result


def list_indicators_names(meta_collection: str = COLLECTIONS["ind_meta"]):
    """Return a simple list of indicators (ind_id only) in storage."""
    indicators = dhm.list_indicators(meta_collection=meta_collection)
    result = []
    for i in indicators:
        result.append(i['ind_id'])

    return result


def review_indicators(meta_collection: str = COLLECTIONS["ind_meta"],
                      dp_collection: str = COLLECTIONS["ind_dps"]):
    """Return a more detailed overview of indicators in storage."""
    result = dhm.review_indicators(meta_collection=meta_collection,
                                   dp_collection=dp_collection,
                                   )

    return result


def get_indicator(ind_id: str,
                  meta_collection: str = COLLECTIONS["ind_meta"],
                  autoload_chart: bool = False,
                  autoload_datapoints: bool = False,
                  ):
    """Return an indicator by ind_id, optionally loading chart and datapoints.

    autoload_chart and autoload_datapoints both default to False for
    performance.  When enabled they load for the earliest_dt to latest_dt
    range.
    """
    try:
        i = dhm.get_indicator(ind_id=ind_id,
                              meta_collection=meta_collection,
                              autoload_datapoints=autoload_datapoints,
                              )[0]
    except IndexError:
        return None

    _require_stored_id(
        i, "ind_id", "Indicator", function_name="get_indicator",
    )
    # The stored class_name attribute tells us which object class to return
    if i["class_name"] == "IndicatorSMA":
        result = IndicatorSMA(description=i["description"],
                              timeframe=i["timeframe"],
                              trading_hours=i["trading_hours"],
                              symbol=i["symbol"],
                              calc_version=i["calc_version"],
                              calc_details=i["calc_details"],
                              ind_id=i["ind_id"],
                              autoload_chart=autoload_chart,
                              name=i["name"],
                              parameters=i["parameters"],
                              )
    elif i["class_name"] == "IndicatorEMA":
        result = IndicatorEMA(description=i["description"],
                              timeframe=i["timeframe"],
                              trading_hours=i["trading_hours"],
                              symbol=i["symbol"],
                              calc_version=i["calc_version"],
                              calc_details=i["calc_details"],
                              ind_id=i["ind_id"],
                              autoload_chart=autoload_chart,
                              name=i["name"],
                              parameters=i["parameters"],
                              )
    elif i["class_name"] == "IndicatorRSI":
        result = IndicatorRSI(description=i["description"],
                              timeframe=i["timeframe"],
                              trading_hours=i["trading_hours"],
                              symbol=i["symbol"],
                              calc_version=i["calc_version"],
                              calc_details=i["calc_details"],
                              ind_id=i["ind_id"],
                              autoload_chart=autoload_chart,
                              name=i["name"],
                              parameters=i["parameters"],
                              )
    elif i["class_name"] == "IndicatorDerivedSMA":
        result = IndicatorDerivedSMA(description=i["description"],
                                     timeframe=i["timeframe"],
                                     trading_hours=i["trading_hours"],
                                     symbol=i["symbol"],
                                     calc_version=i["calc_version"],
                                     calc_details=i["calc_details"],
                                     ind_id=i["ind_id"],
                                     autoload_chart=autoload_chart,
                                     name=i["name"],
                                     parameters=i["parameters"],
                                     )
    else:
        raise ValueError(f"Unable to match class_name of {i['class_name']} "
                         "with a known Indicator() subclass."
                         )
    if autoload_datapoints:
        result.load_datapoints()

    return result


def get_indicator_datapoints(ind_id: str,
                             dp_collection: str = COLLECTIONS["ind_dps"],
                             earliest_dt: str = None,
                             latest_dt: str = None,
                             show_progress: bool = False,
                             ):
    """Return IndicatorDatapoint objects for the given timeframe and ind_id.
    """
    # Retrieve datapoints from storage
    msg = f"Retrieving datapoints for ind_id={ind_id}"
    if earliest_dt or latest_dt:
        msg = " ".join([msg, f"with date range: {earliest_dt} to "
                        f"{latest_dt}"])
    else:
        msg = " ".join([msg, "including all dates available"])
    log.info(msg)
    working = dhm.get_indicator_datapoints(ind_id=ind_id,
                                           dp_collection=dp_collection,
                                           earliest_dt=earliest_dt,
                                           latest_dt=latest_dt,
                                           )
    log.info(f"Retrieved {len(working)} raw datapoint records")

    # Build IndicatorDataPoint objects
    log.info("Building IndicatorDataPoint objects")
    result = []
    total = len(working)
    pbar = start_progbar(show_progress, total,
                         "IndicatorDataPoint objects built")
    for i, d in enumerate(working, start=1):
        _require_stored_id(
            d, "ind_id", "IndicatorDataPoint",
            function_name="get_indicator_datapoints",
        )
        result.append(IndicatorDataPoint(dt=d["dt"],
                                         value=d["value"],
                                         ind_id=d["ind_id"],
                                         epoch=d["epoch"],
                                         name=d["name"],
                                         ))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info(f"Returning {len(result)} datapoints")

    return result


def store_indicator_datapoints(datapoints: list,
                               collection: str = COLLECTIONS["ind_dps"],
                               skip_dupes: bool = True,
                               ):
    """Store datapoints, logging per-call details only at DEBUG.

    Indicator storage invokes this for individual datapoints which is too
    verbose for INFO logging each call.
    """
    log.debug(f"Processing {len(datapoints)} datapoints with "
              f"skip_dupes={skip_dupes}")
    store_dps = []
    r_skipped = []
    for d in datapoints:
        if skip_dupes:
            log.info("Checking for duplicates already in storage")
            stored = get_indicator_datapoints(ind_id=d.ind_id,
                                              earliest_dt=d.dt,
                                              latest_dt=d.dt,
                                              )
            # If all is well we should get 0 or 1 result in the list
            if len(stored) == 0:
                checker = stored
            elif len(stored) == 1:
                checker = stored[0]
            else:
                msg = ("Possible duplicate found, needs a human to review."
                       "There should be 0 or 1 result per dt or these can't "
                       f"be trusted!  Looking for {d} and found {stored}"
                       )
                raise Exception(msg)
            # If the stored datapoint is the same we can skip it, else store it
            if d == checker:
                r_skipped.append(d.to_clean_dict())
            else:
                store_dps.append(d.to_clean_dict())
        else:
            store_dps.append(d.to_clean_dict())

    op_timer = OperationTimer(name="Indicator Datapoints Storage Job")
    log.debug(
        f"Storing {len(store_dps)} datapoints to collection={collection}"
    )
    r_stored = dhm.store_indicator_datapoints(datapoints=store_dps,
                                              collection=collection,
                                              )
    op_timer.stop()
    log.debug(f"Complete: {len(store_dps)} stored, {len(r_skipped)} skipped")
    result = {"skipped": r_skipped,
              "stored": r_stored,
              "elapsed": op_timer,
              }

    return result


def store_indicator(indicator,
                    meta_collection: str = COLLECTIONS["ind_meta"],
                    dp_collection: str = COLLECTIONS["ind_dps"],
                    store_datapoints: bool = True,
                    fast_dps_check: bool = False,
                    show_progress: bool = False,
                    ):
    """Store indicator meta and datapoints in central storage.

    Does not overwrite existing datapoints unless overwrite_dp is True
    """
    op_timer = OperationTimer(name="Indicator Storage Job")
    # First store/replace the indicator meta doc itself
    i = indicator.to_clean_dict()
    i["datapoints"] = len(indicator.datapoints)
    result_ind = dhm.store_indicator(i,
                                     meta_collection=meta_collection,
                                     )
    # Then work on datapoints if asked
    if store_datapoints:
        result_dps = []
        dps_skipped = 0
        dps_stored = 0
        if show_progress:
            progress = 0
            bar_started = False
            bar_total = len(indicator.datapoints)
            bar = None

        # To prevent each datapoint from running it's own query, we'll
        # retrieve all potentially relevant stored datapoints to compare
        # in a single query first and then provide the by epoch.  In theory
        # this should be faster than many queries during the storage loop.
        # Update - it really isn't significantly faster.  Sad face.

        # Determine earliest and latest datapoints in indicator
        earliest = dt_to_epoch(dt.now())
        latest = 0
        for d in indicator.datapoints:
            earliest = min(d.epoch, earliest)
            latest = max(d.epoch, latest)
        earliest_to_store = dt_from_epoch(earliest)
        latest_to_store = dt_from_epoch(latest)

        # Retrieve all stored datapoints for this timeframe
        dps_in_storage = get_indicator_datapoints(
                ind_id=indicator.ind_id,
                earliest_dt=earliest_to_store,
                latest_dt=latest_to_store,
                )

        # Put them in a dict for easier comparison to each datapoint
        checkers = {}
        earliest = dt_to_epoch(dt.now())
        latest = 0
        for d in dps_in_storage:
            checkers[d.epoch] = d
            latest = max(d.epoch, latest)
        latest_stored = latest

        # Loop through all datapoints, providing the stored version if avail
        # to compare.  This avoids spend time storing duplicates.
        for d in indicator.datapoints:
            if fast_dps_check:
                # Only attempt to store if newer than the latest found
                # This is the high speed but less robust mode, useful for
                # daily updates but may leave issues or gaps
                if d.epoch > latest_stored:
                    if show_progress and not bar_started:
                        # Once we find something new enough to store, start the
                        # progress bar up
                        bar = ProgBar(total=bar_total,
                                      desc="stored")
                        bar_started = True
                    s = store_indicator_datapoints([d],
                                                   collection=dp_collection,
                                                   skip_dupes=False)
                else:
                    s = {"skipped": [d.to_clean_dict()],
                         "stored": [],
                         "elapsed": None}
                    bar_total -= 1

            else:
                # Slower mode that verifies each datapoint vs those stored
                # and only writes if it's missing or different
                # If we found a stored datapoint with the same epoch, pass it
                # to the storage function to compare and store on diffs
                if show_progress and not bar_started:
                    bar = ProgBar(total=bar_total,
                                  desc="stored")
                    bar_started = True
                if d.epoch in checkers.keys():
                    # Compare with stored datapoint
                    if d == checkers[d.epoch]:
                        s = {"skipped": [d.to_clean_dict()],
                             "stored": [],
                             "elapsed": None}
                    else:
                        s = store_indicator_datapoints(
                            [d],
                            collection=dp_collection,
                            skip_dupes=False)
                # Otherwise just store it, overwriting any existing
                else:
                    s = store_indicator_datapoints([d],
                                                   collection=dp_collection,
                                                   skip_dupes=False)
            result_dps.append(s)
            dps_skipped += len(s["skipped"])
            dps_stored += len(s["stored"])
            if show_progress and bar_started:
                progress += 1
                bar.update(progress)
    op_timer.stop()
    if show_progress and bar_started:
        bar.finish()

    result = {"indicator": result_ind,
              "datapoints_stored": dps_stored,
              "datapoints_skipped": dps_skipped,
              "elapsed": op_timer,
              "datapoints": result_dps,
              }

    return result


def delete_indicator(ind_id: str,
                     meta_collection: str = COLLECTIONS["ind_meta"],
                     dp_collection: str = COLLECTIONS["ind_dps"],
                     ):
    """Remove an indicator and all its datapoints from storage by ind_id.
    """
    return dhm.delete_indicator(ind_id=ind_id,
                                meta_collection=meta_collection,
                                dp_collection=dp_collection,
                                )


def get_indicators_by_name(name: str,
                           meta_collection: str = COLLECTIONS["ind_meta"],
                           autoload_chart: bool = False,
                           autoload_datapoints: bool = False,
                           ):
    """Return a list of Indicator objects for all indicators with the name.

    autoload_chart and autoload_datapoints both default to False for
    performance.  When enabled they load for the earliest_dt to latest_dt
    range.
    """
    raw_docs = dhm.get_indicators_by_name(name=name,
                                          meta_collection=meta_collection,
                                          )
    result = []
    for doc in raw_docs:
        _require_stored_id(
            doc, "ind_id", "Indicator",
            function_name="get_indicators_by_name",
        )
        common = dict(description=doc["description"],
                      timeframe=doc["timeframe"],
                      trading_hours=doc["trading_hours"],
                      symbol=doc["symbol"],
                      calc_version=doc["calc_version"],
                      calc_details=doc["calc_details"],
                      ind_id=doc["ind_id"],
                      autoload_chart=autoload_chart,
                      name=doc["name"],
                      parameters=doc["parameters"],
                      )
        if doc["class_name"] == "IndicatorSMA":
            ind = IndicatorSMA(**common)
        elif doc["class_name"] == "IndicatorEMA":
            ind = IndicatorEMA(**common)
        elif doc["class_name"] == "IndicatorRSI":
            ind = IndicatorRSI(**common)
        else:
            raise ValueError(
                f"Unable to match class_name of {doc['class_name']} "
                "with a known Indicator() subclass."
            )
        if autoload_datapoints:
            ind.load_datapoints()
        result.append(ind)
    return result


def delete_indicators_by_name(name: str,
                              meta_collection: str = COLLECTIONS["ind_meta"],
                              dp_collection: str = COLLECTIONS["ind_dps"],
                              ):
    """Delete all indicators and their datapoints with the given name."""
    indicators = get_indicators_by_name(name=name,
                                        meta_collection=meta_collection)
    for ind in indicators:
        delete_indicator(ind_id=ind.ind_id,
                         meta_collection=meta_collection,
                         dp_collection=dp_collection,
                         )


##############################################################################
# Symbols

def get_symbol_by_ticker(ticker: str):
    """Return a Symbol by ticker name, caching instances for performance.

    This is a temporary function that should eventually be replaced by
    proper storage and retrieval functions.  Caching reuses Symbol instances
    so their internal caches (e.g., closed_hours_cache) are shared across
    all Charts and Indicators.
    """
    if ticker in ["ES", "DELETEME"]:
        if ticker not in SYMBOL_CACHE:
            SYMBOL_CACHE[ticker] = Symbol(ticker=ticker,
                                          name=ticker,
                                          leverage_ratio=50,
                                          tick_size=0.25,
                                          )
        return SYMBOL_CACHE[ticker]
    else:
        raise ValueError("Only ['ES', 'DELETEME'] is currently supported as "
                         f"Symbol ticker, we got {ticker}")

##############################################################################
# Candles


def store_candle(candle):
    """Write a single Candle() to central storage."""
    log.debug(f"Storing {candle.c_symbol.ticker} "
              f"{candle.c_timeframe} candle at {candle.c_datetime}")
    valid_timeframe(candle.c_timeframe)
    dhm.store_candle(c_datetime=candle.c_datetime,
                     c_timeframe=candle.c_timeframe,
                     c_open=candle.c_open,
                     c_high=candle.c_high,
                     c_low=candle.c_low,
                     c_close=candle.c_close,
                     c_volume=candle.c_volume,
                     c_symbol=candle.c_symbol.ticker,
                     c_epoch=candle.c_epoch,
                     c_date=candle.c_date,
                     c_time=candle.c_time,
                     name=candle.name,
                     )


def store_candles(candles):
    """Write multiple dhtypes.Candle() objects to central storage."""
    for candle in candles:
        store_candle(candle)


def get_candles(start_epoch: int,
                end_epoch: int,
                timeframe: str,
                symbol: str = "ES",
                show_progress: bool = False,
                ):
    """Return candles within the given start and end epochs, inclusive.

    Log the request and final count at INFO; intermediate retrieval and
    object-building milestones are available at DEBUG.
    """
    # Retrieve candle dictionaries from storage
    log_sym = symbol if isinstance(symbol, str) else symbol.ticker
    log.info(f"Retrieving candles from storage for {log_sym} "
             f"{timeframe} between "
             f"{dt_as_str(dt_from_epoch(start_epoch))} and "
             f"{dt_as_str(dt_from_epoch(end_epoch))}")
    result = dhm.get_candles(start_epoch=start_epoch,
                             end_epoch=end_epoch,
                             timeframe=timeframe,
                             symbol=symbol,
                             show_progress=show_progress,
                             )
    log.debug("Finished retrieval from storage")

    # Build Candle() objects from retrieved dictionaries
    log.debug("Building Candle objects from retrieved data")
    candles = []
    total = len(result)
    pbar = start_progbar(show_progress, total,
                         f"{symbol} {timeframe} Candle objects built")
    for i, r in enumerate(result, start=1):
        candles.append(Candle(c_datetime=r["c_datetime"],
                              c_timeframe=r["c_timeframe"],
                              c_open=r["c_open"],
                              c_high=r["c_high"],
                              c_low=r["c_low"],
                              c_close=r["c_close"],
                              c_volume=r["c_volume"],
                              c_symbol=r["c_symbol"],
                              c_epoch=r["c_epoch"],
                              name=r.get("name", DEFAULT_OBJ_NAME)
                              ))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info("Finished building Candle objects, returning "
             f"{len(candles)} candles")

    return candles


def get_lean_candles(start_epoch: int,
                     end_epoch: int,
                     timeframe: str,
                     symbol: str = "ES",
                     ):
    """Return LeanCandle objects within the given epochs, inclusive.

    Candle documents are streamed from storage and converted one at a time,
    so neither full documents nor Candle objects are ever held in memory.
    The result is sorted by datetime, matching Chart candle order.  No
    market hours or event filtering is applied.
    """
    log.info(f"Retrieving lean candles from storage for {symbol} "
             f"{timeframe} between "
             f"{dt_as_str(dt_from_epoch(start_epoch))} and "
             f"{dt_as_str(dt_from_epoch(end_epoch))}")
    candles = [
        LeanCandle(c_datetime=doc["c_datetime"],
                   c_epoch=doc["c_epoch"],
                   c_open=doc["c_open"],
                   c_high=doc["c_high"],
                   c_low=doc["c_low"],
                   c_close=doc["c_close"],
                   )
        for doc in dhm.stream_lean_candle_docs(start_epoch=start_epoch,
                                               end_epoch=end_epoch,
                                               timeframe=timeframe,
                                               symbol=symbol)
    ]
    candles.sort(key=lambda c: c.c_datetime)
    log.info(f"Finished retrieving lean candles, returning {len(candles)}")

    return candles


def review_candles(timeframe: str,
                   symbol="ES",
                   check_integrity: bool = False,
                   show_progress: bool = False,
                   return_detail: bool = False,
                   start_dt=None,
                   end_dt=None,
                   ):
    """Provide aggregate summary data about candles in central storage.

    Options to further check completeness/integrity of candle data and
    provide remediation.

    There is substantial overlap in the integrity checks performed by this
    function with dhutil.compare_candles_vs_csv() validations.  Both are worth
    running as this reviews from a different perspective and covers higher
    timeframes for which we may not have CSVs available to validate against.
    They are complementary despite some redundancy.
    """
    if isinstance(symbol, str):
        symbol = get_symbol_by_ticker(ticker=symbol)
    log_say("Retrieving candles overview from storage")
    log_sym = symbol if isinstance(symbol, str) else symbol.ticker
    log.info(f"Retrieving candles from storage for {log_sym} {timeframe}")
    overview = dhm.review_candles(timeframe=timeframe,
                                  symbol=symbol.ticker,
                                  )
    log_say(f"Finished retrieval from storage for {log_sym} {timeframe}")
    if overview is None:
        log_say(f"No candles found for the specified timeframe {timeframe}")
        return None
    if start_dt is not None:
        # Use passed start_dt only if it's newer than earliest in storage
        start_epoch = max(dt_to_epoch(start_dt),
                          dt_to_epoch(overview["earliest_dt"]))
    else:
        start_epoch = dt_to_epoch(overview["earliest_dt"])
    if end_dt is not None:
        # Use passed end_dt only if it's older than latest in storage
        end_epoch = min(dt_to_epoch(end_dt),
                        dt_to_epoch(overview["latest_dt"]))
    else:
        end_epoch = dt_to_epoch(overview["latest_dt"])
    if check_integrity:
        log_say("Starting integrity checks and gap analysis because "
                "check_integrity=True")
        log_say("Retrieving candles from storage for "
                f"{log_sym} {timeframe} between "
                f"{dt_as_str(dt_from_epoch(start_epoch))} and "
                f"{dt_as_str(dt_from_epoch(end_epoch))}")
        candles = get_candles(timeframe=timeframe,
                              symbol=symbol.ticker,
                              start_epoch=start_epoch,
                              end_epoch=end_epoch,
                              )

        # Build expected candle datetimes first so summarize_candles can
        # derive expected minutes/hours/times dynamically (era-aware)
        dt_stored = []
        for c in candles:
            dt_stored.append(dt_as_str(c.c_datetime))
        start_dt = dt_from_epoch(start_epoch)
        end_dt = dt_from_epoch(end_epoch)
        log_say(f"Fetching all events from storage for {symbol.ticker} in the "
                "target datetime range")
        all_events = get_events(start_epoch=start_epoch,
                                end_epoch=end_epoch,
                                symbol=symbol,
                                )
        log_say("Calculating expected candle datetimes for "
                f"{symbol.ticker} {timeframe} between "
                f"{dt_as_str(start_dt)} and {dt_as_str(end_dt)}")
        dt_expected = expected_candle_datetimes(start_dt=start_dt,
                                                end_dt=end_dt,
                                                symbol=symbol,
                                                timeframe=timeframe,
                                                events=all_events,
                                                show_progress=show_progress,
                                                )

        # Perform a per-era summary check on times vs expected
        log_say("Summarizing retrieved candles per market era")
        era_summaries = []
        status = "OK"
        err_msg = ""

        stored_start_date = start_dt.date()
        stored_end_date = end_dt.date()
        for i, era in enumerate(MARKET_ERAS):
            era_start = era["start_date"]
            if i + 1 < len(MARKET_ERAS):
                era_end = (MARKET_ERAS[i + 1]["start_date"]
                           - timedelta(days=1))
            else:
                era_end = stored_end_date
            slice_start = max(era_start, stored_start_date)
            slice_end = min(era_end, stored_end_date)
            if slice_start > slice_end:
                continue
            # Filter candles and expected datetimes to the current era
            era_candles = [
                c for c in candles
                if (slice_start
                    <= dt_as_dt(c.c_datetime).date()
                    <= slice_end)
            ]
            if not era_candles:
                continue
            era_expected_dts = [
                d for d in dt_expected
                if (slice_start
                    <= dt_as_dt(d).date()
                    <= slice_end)
            ]
            # Summarize the era's candles to get counts and lists
            era_breakdown = summarize_candles(
                timeframe=timeframe,
                symbol=symbol,
                candles=era_candles,
                expected_dts=era_expected_dts,
            )
            era_name = era["name"]
            era_sd = era_breakdown["summary_data"]
            era_se = era_breakdown["summary_expected"]
            era_errors = []
            if era_se is not None:
                # Compare stored vs expected for each key in summary_data
                for k, v in era_se.items():
                    if era_sd[k] != v:
                        stored_vals = era_sd[k]
                        expected_vals = v
                        # For list-type fields, compute set diffs and show
                        # both missing from STORED and unexpected in STORED
                        if (
                            isinstance(stored_vals, list)
                            and isinstance(expected_vals, list)
                        ):
                            missing_from_stored = sorted(
                                set(expected_vals) - set(stored_vals)
                            )
                            unexpected_in_stored = sorted(
                                set(stored_vals) - set(expected_vals)
                            )
                            era_errors.append(
                                f"{k}: missing from STORED="
                                f"{len(missing_from_stored)} "
                                f"{missing_from_stored}; "
                                f"unexpected in STORED="
                                f"{len(unexpected_in_stored)} "
                                f"{unexpected_in_stored}"
                            )
                        else:
                            # For non-list fields, show stored vs expected
                            era_errors.append(
                                f"{k}: STORED={stored_vals} "
                                f"EXPECTED={expected_vals}"
                            )
            else:
                # No expected data defined for this timeframe
                era_errors.append(
                    "Expected data not defined for "
                    f"timeframe: {timeframe}"
                )
            # Store era summary with summary data and any errors found
            era_summaries.append({
                "era_name": era_name,
                "summary_data": era_sd,
                "summary_expected": era_se,
                "errors": era_errors,
            })
            # Accumulate errors into the overall err_msg for reporting
            if era_errors:
                status = "ERROR"
                era_errs_str = " || ".join(era_errors)
                if err_msg:
                    err_msg += " || "
                err_msg += f"[{era_name}] {era_errs_str}"
        summary_data = era_summaries
        summary_expected = None

        # Perform a detailed analysis of stored vs expected timestamps
        log_say("Performing detailed analysis of stored vs expected "
                "candle datetimes")
        log_say("Comparing stored vs expected candles")

        # Convert expected to strings for comparison and review
        dt_expected_str = []
        for d in dt_expected:
            dt_expected_str.append(dt_as_str(d))
        # Ensure we don't have any timestamp duplications
        set_stored = set(dt_stored)
        set_expected = set(dt_expected_str)
        if len(dt_stored) != len(set_stored):
            counters = Counter(dt_stored)
            dupes = []
            for k, v in counters.items():
                if v > 1:
                    dupes.append({k: v})
            raise Exception(f"len(dt_stored) {len(dt_stored)} != "
                            f"len(set(stored) {len(set_stored)}.  Likely "
                            "there are duplicates in stored candle data "
                            "which will corrupt analysis results.  Duplicates "
                            f"found in dt_stored:\n\n{dupes}"
                            )
        if len(dt_expected_str) != len(set_expected):
            counters = Counter(dt_expected_str)
            dupes = []
            for k, v in counters.items():
                if v > 1:
                    dupes.append({k: v})
            raise Exception(f"len(dt_expected) {len(dt_expected)} != "
                            f"len(set(expected) {len(set_expected)}.  Likely "
                            "there is a problem in expected candle calcs "
                            "which will corrupt analysis results.  Duplicates "
                            f"found in dt_expected:\n\n{dupes}"
                            )

        # Check for differences between stored and expected candle sets
        # and parse results into a few helpful views
        missing_from_stored = sorted(set_expected - set_stored)
        missing_candles_count = len(missing_from_stored)
        missing_candles_by_date = defaultdict(list)
        for c in missing_from_stored:
            k = c.split(' ')[0]
            v = c.split(' ')[1]
            missing_candles_by_date[k].append(v)
        missing_candles_by_date = sort_dict(dict(missing_candles_by_date))
        missing_count_by_date = {}
        for k, v in missing_candles_by_date.items():
            missing_count_by_date[k] = len(v)
        missing_candles_by_hour = defaultdict(list)
        for c in missing_from_stored:
            k = c.split(' ')[1].split(':')[0]
            missing_candles_by_hour[k].append(c)
        missing_candles_by_hour = sort_dict(dict(missing_candles_by_hour))
        missing_count_by_hour = {}
        for k, v in missing_candles_by_hour.items():
            missing_count_by_hour[k] = len(v)
        unexpected_in_stored = sorted(set_stored - set_expected)
        unexpected_candles_count = len(unexpected_in_stored)
        # Log individual candle issues at DEBUG level
        for c in missing_from_stored:
            log.debug(f"{symbol} {timeframe} MISSING: {c}")
        for c in unexpected_in_stored:
            log.debug(f"{symbol} {timeframe} UNEXPECTED: {c}")
        # Create human digestible ranges
        missing_ranges = rangify_candle_times(times=missing_from_stored,
                                              timeframe=timeframe)
        unexpected_ranges = rangify_candle_times(times=unexpected_in_stored,
                                                 timeframe=timeframe,
                                                 )
        gap_analysis = {"missing_candles_count": missing_candles_count,
                        "unexpected_candles_count": unexpected_candles_count,
                        "missing_candles": missing_from_stored,
                        "unexpected_candles": unexpected_in_stored,
                        "missing_candles_ranges": missing_ranges,
                        "unexpected_candles_ranges": unexpected_ranges,
                        }
        if missing_candles_count > 0:
            status = "ERROR"
            if err_msg != "":
                err_msg += " || "
            err_msg += f"{missing_candles_count} missing from STORED "
        if unexpected_candles_count > 0:
            status = "ERROR"
            if err_msg != "":
                err_msg += " || "
            err_msg += (f"{unexpected_candles_count} unexpected candles "
                        "in STORED")
        integrity_data = {"status": status, "err_msg": err_msg}
    else:
        log_say("Skipping integrity checks and gap analysis because "
                "check_integrity=False")
        integrity_data = None
        summary_data = None
        summary_expected = None
        gap_analysis = None

    if return_detail:
        log_say("Returning detailed review")
        result = {"overview": overview,
                  "integrity_data": integrity_data,
                  "summary_data": summary_data,
                  "summary_expected": summary_expected,
                  "gap_analysis": gap_analysis,
                  "missing_count_by_date": missing_count_by_date,
                  "missing_count_by_hour": missing_count_by_hour,
                  "missing_candles_by_date": missing_candles_by_date,
                  "missing_candles_by_hour": missing_candles_by_hour,
                  }
    else:
        log_say("Returning summary review")
        result = {"overview": overview,
                  "integrity_data": integrity_data,
                  "gap_analysis": gap_analysis,
                  }
        if result["gap_analysis"] is not None:
            result["gap_analysis"].pop("missing_candles")
            result["gap_analysis"].pop("unexpected_candles")

    return result


def delete_candles(timeframe: str,
                   symbol: str,
                   earliest_dt=None,
                   latest_dt=None,
                   ):
    """Delete candles from central storage en masse or for a datetime range.
    """
    if earliest_dt is None and latest_dt is None:
        return dhm.clear_collection(f"candles_{symbol}_{timeframe}")
    else:
        return dhm.delete_candles(timeframe=timeframe,
                                  symbol=symbol,
                                  earliest_dt=earliest_dt,
                                  latest_dt=latest_dt,
                                  )


def delete_candles_by_field(symbol: str,
                            timeframe: str,
                            field: str,
                            value,
                            ):
    """Delete candles from central storage with 'field' matching 'value'.

    Typically used to delete by name or other identifying fields.

    Example to delete all candles with name=="DELETEME"::

        delete_candles_by_field(symbol="ES", timeframe="1m",
                                field="name", value="DELETEME")
    """
    return dhm.delete_candles_by_field(symbol=symbol,
                                       timeframe=timeframe,
                                       field=field,
                                       value=value,
                                       )


##############################################################################
# Events
def store_event(event):
    """Write a single Event() to central storage."""
    if not isinstance(event, Event):
        raise TypeError(f"event {type(event)} must be a "
                        "<class Event> object")
    log.debug(f"Storing event: {str(event)}")
    result = dhm.store_event(start_dt=event.start_dt,
                             end_dt=event.end_dt,
                             symbol=event.symbol.ticker,
                             category=event.category,
                             tags=event.tags,
                             notes=event.notes,
                             start_epoch=event.start_epoch,
                             end_epoch=event.end_epoch,
                             name=event.name,
                             )

    return result


def get_events(symbol="ES",
               start_epoch: int = None,
               end_epoch: int = None,
               categories: list = None,
               tags: list = None,
               show_progress: bool = False,
               ):
    """Return events starting within the given start and end epochs, inclusive.

    Note: events that end after end_epoch are included so long as they
    start before or on it.
    """
    if isinstance(symbol, str):
        symbol = get_symbol_by_ticker(ticker=symbol)
    if start_epoch is None:
        start_epoch = 0
    if end_epoch is None:
        end_epoch = dt_to_epoch(dt.now())

    # Retrieve events from storage
    msg = (f"Retrieving events for {symbol.ticker} between "
           f"{dt_as_str(dt_from_epoch(start_epoch))} and "
           f"{dt_as_str(dt_from_epoch(end_epoch))}")
    if categories:
        " ".join([msg, f"Filtering by categories: {categories}"])
    if tags:
        " ".join([msg, f"Filtering by tags: {tags}"])
    log.info(msg)
    result = dhm.get_events(start_epoch=start_epoch,
                            end_epoch=end_epoch,
                            symbol=symbol.ticker,
                            categories=categories,
                            tags=tags,
                            )
    log.info(f"Retrieved {len(result)} event records from storage")

    # Build Event objects
    log.info("Building Event objects")
    events = []
    total = len(result)
    pbar = start_progbar(show_progress, total,
                         "Event objects built")
    for i, r in enumerate(result, start=1):
        events.append(Event(start_dt=r["start_dt"],
                            end_dt=r["end_dt"],
                            symbol=symbol,
                            category=r["category"],
                            tags=r["tags"],
                            notes=r["notes"],
                            name=r["name"],
                            ))
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info(f"Returning {len(events)} events")

    return events


def clear_events(symbol: str,
                 earliest_dt=None,
                 latest_dt=None,
                 ):
    """Deletes events from central storage."""
    if earliest_dt is None and latest_dt is None:
        return dhm.clear_collection(f"events_{symbol}")
    else:
        return "Sorry, Dusty hasn't written code for select timeframes yet"


def delete_events_by_field(symbol: str,
                           field: str,
                           value,
                           ):
    """Delete events from central storage with 'field' matching 'value'.

    Typically used to delete by name or category fields.

    Example to delete all events with name=="DELETEME":
    delete_events_by_field(symbol="ES", field="name", value="DELETEME")
    """
    return dhm.delete_events_by_field(symbol=symbol,
                                      field=field,
                                      value=value,
                                      )
