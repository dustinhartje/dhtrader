"""Low-level MongoDB operations for dhtrader data storage and retrieval.

This module provides MongoDB operations for candles, trades, backtests,
indicators, and events. These functions are wrapped by corresponding
functions in dhstore.py, which provides a storage abstraction layer
to allow migration to a different database without requiring changes
to higher-level code.

Running this script ad hoc will perform a basic connect, write, read test.

REF: https://github.com/mongodb-university/atlas_starter_python/blob
     /master/atlas-starter.py
"""

import os
import re
import sys
import pymongo
from pymongo import ReplaceOne
from pymongo.errors import BulkWriteError, OperationFailure, PyMongoError
import logging
from time import perf_counter
from dotenv import load_dotenv, find_dotenv
from datetime import datetime as dt
from typing import Generator
from bson import BSON
from bson.errors import BSONError
from .dhcommon import (
    ProgBar, prompt_yn, valid_timeframe, dt_as_str, dt_from_epoch,
    dt_to_epoch)

log = logging.getLogger("dhmongo")
log.addHandler(logging.NullHandler())


# Establish mongo connection parameters and client
MONGO_ENV_FILE = 'mongo.env'
load_dotenv(find_dotenv(MONGO_ENV_FILE))

MONGO_CONN = os.getenv("MONGO_CONN")
MONGO_DB = os.getenv("MONGO_DB")
if MONGO_CONN is None:
    raise Exception(f"Unable to retrieve MONGO_CONN from {MONGO_ENV_FILE}")
if MONGO_DB is None:
    raise Exception(f"Unable to retrieve MONGO_DB from {MONGO_ENV_FILE}")

try:
    mc = pymongo.MongoClient(MONGO_CONN)
    db = mc[MONGO_DB]
except Exception:
    print("\n\nWell that failed.  So sad!")
    print("\nThere's a good chance it's because my current IP address is not "
          "allowed on the Atlas side.")
    print("Log into the Atlas web interface > Clusters > Cluster0 > Connect "
          "button.  It should show a dialogue that allows me to add it.")
    print("If this keeps happening maybe add a subnet range too?")
    sys.exit()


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
def _configuration_error(value, message: str):
    """Reject an invalid configuration before contacting MongoDB."""
    log.critical(
        "verify_database_configuration: %s; value=%r", message, value
    )
    raise ValueError(f"verify_database_configuration: {message}")


def _validate_database_configuration(configuration: dict) -> None:
    """Check the structure of a MongoDB configuration supplied by the caller.

    ``configuration`` is a dictionary loaded by the application from its
    provisioning JSON file, which describes the expected databases,
    collections, and indexes. This function does not locate or load files.
    See README.md, "Checking Your MongoDB Setup", for the configuration
    format, examples, and supported settings.

    Return None when valid; otherwise log the problem and raise ValueError.
    This function only validates the dictionary: it makes no MongoDB
    requests, checks no existing storage, and changes no data.
    """
    def require_shape(value, fields, location):
        """Require exactly the documented fields at one configuration level."""
        if not isinstance(value, dict) or set(value) != set(fields):
            _configuration_error(location, "invalid configuration fields")

    def require_names(value, location):
        """Require a nonempty mapping of named databases or collections."""
        if not isinstance(value, dict) or not value:
            _configuration_error(location, "expected named entries")
        for name in value:
            if (
                not isinstance(name, str) or not name.strip()
                or "\0" in name
            ):
                _configuration_error(name, f"invalid name at {location}")

    require_shape(configuration, ("schema_version", "databases"), "root")
    if (
        type(configuration["schema_version"]) is not int
        or configuration["schema_version"] != 1
    ):
        _configuration_error(
            configuration["schema_version"], "unsupported schema_version"
        )
    require_names(configuration["databases"], "databases")
    for database, definition in configuration["databases"].items():
        if (
            any(character in database for character in ' /\\."$*<>:|?')
            or len(database.encode("utf8")) >= 64
        ):
            _configuration_error(database, "invalid Mongo database name")
        require_shape(definition, ("collections",), database)
        require_names(definition["collections"], database)
        for collection, details in definition["collections"].items():
            location = f"{database}.{collection}"
            require_shape(details, ("indexes",), location)
            if not isinstance(details["indexes"], list):
                _configuration_error(location, "expected index array")
            seen_indexes = set()
            for index in details["indexes"]:
                require_shape(index, ("keys", "unique"), location)
                if (
                    type(index["unique"]) is not bool
                    or not isinstance(index["keys"], list)
                    or not index["keys"]
                ):
                    _configuration_error(location, "invalid index")
                fields = set()
                for pair in index["keys"]:
                    if (
                        not isinstance(pair, list) or len(pair) != 2
                        or not isinstance(pair[0], str)
                        or not pair[0].strip() or "\0" in pair[0]
                        or (pair[0].isascii() and pair[0].isdigit())
                        or pair[0] in fields or type(pair[1]) is not int
                        or pair[1] not in (-1, 1)
                    ):
                        _configuration_error(
                            pair, f"invalid ordered index keys at {location}"
                        )
                    fields.add(pair[0])
                identity = tuple(tuple(pair) for pair in index["keys"])
                if identity in seen_indexes:
                    _configuration_error(location, "duplicate index keys")
                seen_indexes.add(identity)


def _configuration_index_matches(actual: dict, desired: dict) -> bool:
    """Check whether index settings match the configured requirements.

    Extra sparse, partial, TTL, collation, or other behavioral options must
    not be mistaken for the ordinary index requested by configuration.
    """
    ordinary_fields = {"v", "ns", "name", "key", "unique"}
    return (
        (actual.get("unique") is True) == desired["unique"]
        and all(
            field in ordinary_fields
            or (field in ("sparse", "hidden") and value is False)
            for field, value in actual.items()
        )
    )


def verify_database_configuration(
        configuration: dict, *, database: str = None) -> dict:
    """Check Mongo databases, collections and indexes match expectations.

    The caller loads the JSON configuration; this library owns no deployment
    paths or application-specific database/index definitions. Omit database
    to inspect all configured databases, or name one configured database.
    Uses the environment-selected client without switching the primary db.

    Return {"ok": bool, "issues": list}. Each issue contains database,
    collection (or None), ordered index keys (or None), and reason:
    missing_database, missing_collection, missing_index, or
    index_options_mismatch. Missing parents are reported once rather than
    repeating every missing child. Index names and unrelated indexes do not
    affect compatibility. No records, collections, or indexes are created.

    Invalid configuration raises ValueError before any Mongo request.
    Connection/permission errors propagate, never becoming a successful
    report. A successful inspection is a point-in-time observation, not a
    guarantee against subsequent administrative changes or an automatic
    storage gate.
    """
    log.info("verify_database_configuration: database=%r", database)
    time_verify_configuration = perf_counter()
    _validate_database_configuration(configuration)
    definitions = configuration["databases"]
    if database is not None:
        if not isinstance(database, str) or database not in definitions:
            _configuration_error(database, "database not in configuration")
        definitions = {database: definitions[database]}
    issues = []
    existing_databases = mc.list_database_names()
    for database_name, definition in definitions.items():
        if database_name not in existing_databases:
            issues.append({
                "database": database_name, "collection": None,
                "keys": None, "reason": "missing_database",
            })
            continue
        target = mc[database_name]
        existing_collections = target.list_collection_names()
        for collection, details in definition["collections"].items():
            if collection not in existing_collections:
                issues.append({
                    "database": database_name, "collection": collection,
                    "keys": None, "reason": "missing_collection",
                })
                continue
            actual_indexes = list(target[collection].list_indexes())
            for desired in details["indexes"]:
                same_keys = [
                    actual for actual in actual_indexes
                    if list(actual["key"].items()) == [
                        tuple(pair) for pair in desired["keys"]
                    ]
                ]
                if not any(
                    _configuration_index_matches(actual, desired)
                    for actual in same_keys
                ):
                    reason = (
                        "index_options_mismatch" if same_keys
                        else "missing_index"
                    )
                    issues.append({
                        "database": database_name, "collection": collection,
                        "keys": [pair[:] for pair in desired["keys"]],
                        "reason": reason,
                    })
    result = {"ok": not issues, "issues": issues}
    if issues:
        log.error("verify_database_configuration: issues=%r", issues)
    log.debug(
        "verify_database_configuration: elapsed=%.6fs",
        perf_counter() - time_verify_configuration,
    )
    log.info(
        "verify_database_configuration: ok=%s, issues=%s",
        result["ok"], len(issues),
    )
    return result


def review_database():
    """Quick function to gather useful information about the state of mongo."""
    raw = db.command("dbstats")
    overview = {"collection": raw["collections"],
                "objects": raw["objects"],
                "data_GB": round(raw["dataSize"]/1024/1024/1024, 2),
                "storage_GB": round(raw["storageSize"]/1024/1024/1024, 2),
                }
    result = {"raw": raw,
              "overview": overview,
              }

    return result


def list_collections():
    """List all current collections in mongo."""
    return db.list_collection_names()


def clear_collection(collection: str):
    """Delete all records from a collection, preserving indexes and settings.
    """
    c = db[collection]
    if not prompt_yn(f"Clear all records from collection "
                     f"'{collection}'? This cannot be undone.  You should "
                     "probably do a backup first..."):
        return None

    return c.delete_many({})


def drop_collection(collection: str):
    """Irretrievable drops a collection from the store.

    Use carefully!
    """
    c = db[collection]
    if not prompt_yn(f"Drop collection '{collection}'? This cannot be"
                     "undone and will delete all data, indexes, and other "
                     "collection settings. You probably actually want to "
                     "use clear_collection() instead, right?  Are you "
                     "SURE you want to drop this?"):
        return None

    return c.drop()


def get_all_records_by_collection(collection: str,
                                  limit=0,
                                  show_progress: bool = False,
                                  ):
    """Return records from a collection, typically via dhstore wrappers.

    limit defaults to 0 which returns all records.
    """
    c = db[collection]
    total = c.count_documents({})
    if limit > 0:
        total = min(total, limit)
    pbar = start_progbar(show_progress, total,
                         f"records fetched from {collection}")
    cursor = c.find().limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def run_query(query,
              collection: str,
              show_progress: bool = False,
              limit: int = 0):
    """Run a standard mongo query and return the result.

    limit defaults to 0 which returns all matching records.
    """
    c = db[collection]
    total = c.count_documents(query)
    if limit > 0 and total > limit:
        total = limit
    pbar = start_progbar(show_progress, total,
                         f"records fetched from {collection}")
    cursor = c.find(query)
    if limit > 0:
        cursor = cursor.limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def count_records(collection: str,
                  query: dict = None,
                  *,
                  database: str = None,
                  ) -> int:
    """Return count of documents matching query in collection.

    query defaults to {} to count all documents in the collection.
    database defaults to the existing primary database.
    """
    if query is None:
        query = {}
    target_db = db if database is None else mc[database]
    c = target_db[collection]
    return c.count_documents(query)


def estimate_record_count(collection: str, query: dict = None) -> int:
    """Return the document count for collection, estimated when unfiltered.

    Without a query the count comes from collection metadata instead of a
    scan, which is fast on very large collections.  With a query it is an
    exact count of matching documents.
    """
    if query is None:
        return db[collection].estimated_document_count()
    return db[collection].count_documents(query)


def _has_full_unique_index(collection: str, fields: list) -> bool:
    """Return True when a full unique index covers exactly these fields.

    A full index is unique, not partial and not sparse.  MongoDB rejects
    duplicate values (or value combinations, for several fields) for such
    an index, so no duplicate scan is needed for them.
    """
    wanted = set(fields)
    for index in db[collection].index_information().values():
        index_fields = [name for name, _ in index["key"]]
        if (
                len(index_fields) == len(wanted)
                and set(index_fields) == wanted
                and index.get("unique")
                and not index.get("sparse")
                and "partialFilterExpression" not in index):
            return True
    return False


def review_duplicate_keys(collection: str,
                          fields: list,
                          query: dict = None,
                          ) -> dict:
    """Return how many documents exist and which field combinations repeat.

    A key is the combination of values in fields (null when absent).  A
    combination covered by a full unique index cannot repeat, so the
    duplicate scan is skipped; otherwise the keys are grouped server-side.
    query optionally restricts the documents checked.

    Returns a dict with total_docs, unique_keys and duplicate_keys, a list
    of {"values": [...], "count": int} for each repeated key, with values
    in the order of fields.
    """
    if _has_full_unique_index(collection, fields):
        total_docs = estimate_record_count(collection, query)
        return {"total_docs": total_docs,
                "unique_keys": total_docs,
                "duplicate_keys": [],
                }
    pipeline = [] if query is None else [{"$match": query}]
    pipeline += [
        {"$group": {
            "_id": {f"f{i}": f"${field}" for i, field in enumerate(fields)},
            "count": {"$sum": 1},
        }},
        {"$facet": {
            "duplicates": [{"$match": {"count": {"$gt": 1}}}],
            "totals": [{"$group": {"_id": None,
                                   "keys": {"$sum": 1},
                                   "docs": {"$sum": "$count"}}}],
        }},
    ]
    facet = next(db[collection].aggregate(pipeline, allowDiskUse=True))
    totals = facet["totals"][0] if facet["totals"] else {"keys": 0,
                                                         "docs": 0}
    return {
        "total_docs": totals["docs"],
        "unique_keys": totals["keys"],
        "duplicate_keys": [
            {"values": [doc["_id"][f"f{i}"] for i in range(len(fields))],
             "count": doc["count"]}
            for doc in facet["duplicates"]
        ],
    }


def review_unique_field(collection: str,
                        field: str,
                        query: dict = None,
                        sample_limit: int = 10,
                        ) -> dict:
    """Return missing value and duplicate findings for one field.

    Runs server-side so documents are never loaded in bulk.  A value is
    missing when it is null, absent, or a string of only ASCII whitespace.
    Duplicates are counted per repeated value, not per extra document.  A
    field covered by a full unique index cannot hold duplicates, so the
    duplicate scan is skipped for it; otherwise the values are grouped
    server-side.  query optionally restricts the documents checked.

    Returns a dict with missing_count, missing_samples (up to
    sample_limit {"_id": str, field: value} dicts), duplicate_count and
    duplicate_samples (up to sample_limit {"value", "count"} dicts, most
    frequent first).
    """
    c = db[collection]
    # The string range bounds the index scan to values that can only start
    # with ASCII whitespace; the regex then confirms all of them.
    missing_query = {"$or": [
        {field: None},
        {field: {"$gte": "", "$lt": "!", "$regex": r"^\s*$"}},
    ]}
    if query is not None:
        missing_query = {"$and": [query, missing_query]}
    missing_count = c.count_documents(missing_query)
    missing_samples = [
        {"_id": str(doc["_id"]), field: doc.get(field)}
        for doc in c.find(missing_query, {field: 1}).limit(sample_limit)
    ]

    duplicate_count = 0
    duplicate_samples = []
    if not _has_full_unique_index(collection, [field]):
        pipeline = [] if query is None else [{"$match": query}]
        pipeline += [
            {"$match": {field: {
                "$ne": None,
                "$not": {"$regex": r"^\s*$"},
            }}},
            {"$group": {"_id": f"${field}", "count": {"$sum": 1}}},
            {"$match": {"count": {"$gt": 1}}},
            {"$facet": {
                "samples": [
                    {"$sort": {"count": -1}},
                    {"$limit": sample_limit},
                ],
                "total": [{"$count": "duplicates"}],
            }},
        ]
        facet = next(c.aggregate(pipeline, allowDiskUse=True))
        if facet["total"]:
            duplicate_count = facet["total"][0]["duplicates"]
        duplicate_samples = [
            {"value": doc["_id"], "count": doc["count"]}
            for doc in facet["samples"]
        ]

    return {
        "missing_count": missing_count,
        "missing_samples": missing_samples,
        "duplicate_count": duplicate_count,
        "duplicate_samples": duplicate_samples,
    }


def find_documents_by_fields_regex(collection: str,
                                   fields: list,
                                   regex: str,
                                   match_values: dict = None,
                                   return_fields: list = None,
                                   ) -> list:
    """Return documents where any of fields matches regex, once each.

    Documents carry _id plus the fields and return_fields.  match_values
    is an optional dict of field: value that every returned document must
    also equal.

    Matches are found from the distinct values of each field, which an
    index on the field answers without scanning documents.  Only the
    matching documents are then fetched.  If the distinct values are too
    many to return in one reply, the regex is applied by the database
    instead.  Non-string values never match.
    """
    c = db[collection]
    base = dict(match_values) if match_values else {}
    projection = {name: 1 for name in list(fields) + list(return_fields or [])}
    pattern = re.compile(regex)
    found = {}
    for field in fields:
        try:
            matching_values = [
                value for value in c.distinct(field, base)
                if isinstance(value, str) and pattern.search(value)
            ]
            if not matching_values:
                continue
            condition = {field: {"$in": matching_values}}
        except OperationFailure:
            condition = {field: {"$regex": regex}}
        query = {"$and": [base, condition]} if base else condition
        for doc in c.find(query, projection):
            found[doc["_id"]] = doc
    return list(found.values())


def find_documents_above_values(collection: str,
                                thresholds: dict,
                                ) -> list:
    """Return documents where any field is greater than its threshold.

    thresholds maps each field name to the value it must exceed.  All
    fields are checked in a single pass over the collection.  Only _id,
    name and the thresholded fields are returned.  Values of a different
    type than the threshold never match.
    """
    if not thresholds:
        return []
    query = {"$or": [
        {field: {"$gt": value}} for field, value in thresholds.items()
    ]}
    projection = {"name": 1}
    projection.update({field: 1 for field in thresholds})
    return list(db[collection].find(query, projection))


def count_records_by_field(collection: str,
                           field: str,
                           ):
    """Return aggregation with count of records split by a single field."""
    c = db[collection]
    result = list(c.aggregate([{"$group": {"_id": f"${field}",
                                           "count": {"$sum": 1},
                                           }}]))
    for r in result:
        r[field] = r.pop("_id")

    return result


def list_values_by_regex_match(values_field: str,
                               regex_field: str,
                               regex: str,
                               collection: str,
                               ):
    """Return unique values in values_field split by regex match/nomatch.

    Example: review tags based on whether a Trade closed in the autoclose
    timeframe, i.e. split by those closing at 15:55:00 vs. those that do
    not.
    """
    c = db[collection]
    pipeline = [
        {
            # Add a field to categorize by match vs no match
            "$addFields": {
                "matches_regex": {
                    "$cond": {
                        "if": {"$regexMatch":
                               {"input": f"${regex_field}",
                                "regex": regex}
                               },
                        "then": True,
                        "else": False
                    }
                }
            }
        },
        {
            # Group and collect unique values
            "$group": {
                "_id": "$matches_regex",
                "unique_values": {"$addToSet": f"${values_field}"}
            }
        }
    ]
    return list(c.aggregate(pipeline))


def update_records_value(search: dict,
                         update_field: str,
                         update_value: str,
                         collection: str,
                         ):
    """Update all records matching a mongo filter with a new field value.

    'search' should be a dict representing the mongo filter.

    Example replacing bt_id 'foo' with 'bar' on all matching backtests::

        update_record_value(
            search={"bt_id": "foo"},
            update_field="bt_id",
            update_value="bar",
            collection="backtests"
        )
    """
    c = db[collection]
    result = c.update_many(search,
                           {"$set": {update_field: update_value}}
                           )

    return result


def delete_one_document(query: dict,
                        collection: str,
                        ):
    """Delete a single document from storage using the provided query.

    This is primarily called by more specific functions in dhstore.py for
    individual object types using relevant parameters to build the query
    there.
    """
    c = db[collection]
    result = c.delete_one(query)

    return result


def store_custom_document(document: dict,
                          collection: str,
                          ):
    """Upsert a single custom document by doc_id.

    doc_id is guaranteed present by store_custom_documents() before
    this is called.

    Args:
        document: Dict with a pre-assigned doc_id field.
        collection: Target collection name.

    Returns:
        The stored document dict as returned by MongoDB.
    """
    c = db[collection]
    result = c.find_one_and_replace(
        {"doc_id": document["doc_id"]},
        document,
        upsert=True,
        return_document=pymongo.ReturnDocument.AFTER,
    )
    return result


def get_custom_documents_by_field(collection: str,
                                  field: str,
                                  value,
                                  limit: int = 0,
                                  *,
                                  database: str = None,
                                  ):
    """Return documents matching field==value from collection.

    Args:
        collection: Source collection name.
        field: Field name to filter on.
        value: Value to match.
        limit: Maximum documents to return; 0 means no limit.
        database: Optional database name on the existing Mongo client.

    Returns:
        list of dicts, insertion order preserved.
    """
    target_db = db if database is None else mc[database]
    c = target_db[collection]
    cursor = c.find({field: value})
    if limit > 0:
        cursor = cursor.limit(limit)
    return list(cursor)


def get_all_custom_documents(collection: str,
                             limit: int = 0,
                             ):
    """Return all documents from collection.

    Args:
        collection: Source collection name.
        limit: Maximum documents to return; 0 means no limit.

    Returns:
        list of dicts, insertion order preserved.
    """
    c = db[collection]
    cursor = c.find({})
    if limit > 0:
        cursor = cursor.limit(limit)
    return list(cursor)


def delete_custom_documents_by_field(collection: str,
                                     field: str,
                                     value,
                                     *,
                                     database: str = None,
                                     ):
    """Delete all documents matching field==value from collection.

    Args:
        collection: Target collection name.
        field: Field name to match on.
        value: Value to match.
        database: Optional database name on the existing Mongo client.

    Returns:
        pymongo DeleteResult.
    """
    target_db = db if database is None else mc[database]
    c = target_db[collection]
    return c.delete_many({field: value})


def bulk_upsert_documents(
        collection: str,
        documents: list,
        identity_field: str,
        *,
        database: str = None,
        ) -> dict:
    """Store or replace custom documents using their IDs.

    Each document must be a BSON-compatible dict with a non-blank string
    identity. The input batch is validated completely before any write.
    Match existing documents using identity_field then apply replacements.
    """
    if not isinstance(documents, (list, tuple)):
        log.critical(
            "bulk_upsert_documents: documents must be a list or tuple, "
            f"got {type(documents)!r}"
        )
        raise ValueError("documents must be a list or tuple")
    if not documents:
        log.critical("bulk_upsert_documents: documents batch is empty")
        raise ValueError("documents must be a non-empty batch")
    if not isinstance(identity_field, str) or not identity_field.strip():
        log.critical(
            "bulk_upsert_documents: invalid identity_field "
            f"{identity_field!r}"
        )
        raise ValueError("identity_field must be a non-blank string")

    operations = []
    identities = set()
    for index, document in enumerate(documents):
        if not isinstance(document, dict):
            log.critical(
                "bulk_upsert_documents: document at index "
                f"{index} is not a dict: {type(document)!r}"
            )
            raise ValueError(
                f"document at index {index} must be a dict"
            )

        identity = document.get(identity_field)
        if not isinstance(identity, str) or not identity.strip():
            log.critical(
                "bulk_upsert_documents: document at index "
                f"{index} has invalid identity {identity!r}"
            )
            raise ValueError(
                f"document at index {index} must have a non-blank "
                f"string {identity_field!r}"
            )
        if identity in identities:
            log.critical(
                "bulk_upsert_documents: duplicate identity "
                f"{identity!r} at index {index}"
            )
            raise ValueError(
                f"duplicate identity {identity!r} in documents"
            )
        identities.add(identity)

        try:
            BSON.encode(document)
        except (BSONError, OverflowError, TypeError, ValueError) as exc:
            log.critical(
                "bulk_upsert_documents: document at index "
                f"{index} is not BSON-compatible: {exc}"
            )
            raise ValueError(
                f"document at index {index} is not BSON-compatible: {exc}"
            ) from exc

        operations.append(
            ReplaceOne({identity_field: identity}, document, upsert=True)
        )

    target_db = db if database is None else mc[database]
    try:
        result = target_db[collection].bulk_write(
            operations,
            ordered=True,
        )
    except PyMongoError as exc:
        log.critical(
            "bulk_upsert_documents: bulk write failed for "
            f"{collection!r}: {exc}"
        )
        raise

    if not result.acknowledged:
        log.critical(
            "bulk_upsert_documents: write acknowledgement missing for "
            f"{collection!r}"
        )
        raise RuntimeError(
            f"bulk write to {collection!r} was not acknowledged"
        )

    return {
        "acknowledged": result.acknowledged,
        "attempted_count": len(operations),
        "matched_count": result.matched_count,
        "modified_count": result.modified_count,
        "upserted_count": result.upserted_count,
    }


def iter_custom_documents_by_field(
        collection: str,
        field: str,
        value,
        *,
        database: str = None,
        batch_size: int = 1000,
        limit: int = 0,
        ) -> Generator[dict, None, None]:
    """Return a closable iterator of matching custom documents.

    batch_size bounds driver fetches. limit=0 streams without a total limit.
    The Mongo cursor closes on exhaustion, error, or explicit iterator close.
    """
    if (not isinstance(batch_size, int) or isinstance(batch_size, bool)
            or batch_size <= 0):
        log.critical(
            "iter_custom_documents_by_field: invalid batch_size "
            f"{batch_size!r}"
        )
        raise ValueError("batch_size must be a positive integer")
    if (not isinstance(limit, int) or isinstance(limit, bool)
            or limit < 0):
        log.critical(
            "iter_custom_documents_by_field: invalid limit "
            f"{limit!r}"
        )
        raise ValueError("limit must be a non-negative integer")

    def _iterate():
        """Iterate over matching custom documents."""
        cursor = None
        try:
            target_db = db if database is None else mc[database]
            cursor = target_db[collection].find({field: value})
            cursor.batch_size(batch_size)
            if limit > 0:
                cursor.limit(limit)
            yield from cursor
        finally:
            if cursor is not None:
                cursor.close()

    return _iterate()

##############################################################################
# GridFS image storage


def store_image(
        image_data: bytes,
        metadata: dict,
        bucket: str,
        ) -> str:
    """Write binary image data and metadata to GridFS.

    Uses GridFSBucket with the given bucket prefix.  The metadata
    dict must include image_id (the stable human-readable key built
    from name and created_epoch); it is stored as GridFS file metadata
    so subsequent queries by image_id can resolve the internal ObjectId.

    Args:
        image_data: Raw bytes of the image.
        metadata: Dict of metadata fields to embed in the GridFS file
            document.  Must contain image_id and name.
        bucket: GridFS bucket prefix (e.g., "images").

    Returns:
        str: The image_id from the metadata dict.
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    filename = metadata.get("filename") or metadata.get("image_id", "image")
    grid_in = fs.open_upload_stream(
        filename,
        metadata=metadata,
    )
    try:
        grid_in.write(image_data)
        grid_in.close()
    except Exception:
        # close()/write() may have already committed chunk documents
        # before failing on the files document insert (e.g. a
        # duplicate metadata.image_id raising FileExists); abort()
        # removes any such orphaned chunks so the failure leaves no
        # trace in <bucket>.chunks.
        grid_in.abort()
        raise
    return metadata["image_id"]


def get_image_data(image_id: str, bucket: str) -> bytes:
    """Return raw binary data for the image identified by image_id.

    The internal GridFS ObjectId (_id) is resolved by querying the
    files sub-collection for image_id rather than used directly;
    the public API always accepts image_id as the primary key
    so callers never need to manage ObjectIds.

    Args:
        image_id: The stable image_id string assigned at creation.
        bucket: GridFS bucket prefix.

    Returns:
        bytes: Raw binary content.

    Raises:
        KeyError: If no image with the given image_id is found.
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    # Resolve the internal ObjectId from the image_id metadata field.
    files_coll = db[f"{bucket}.files"]
    doc = files_coll.find_one({"metadata.image_id": image_id})
    if doc is None:
        raise KeyError(
            f"get_image_data: no image found with image_id={image_id!r}"
        )
    with fs.open_download_stream(doc["_id"]) as grid_out:
        return grid_out.read()


def get_image_by_id(image_id: str, bucket: str) -> tuple:
    """Return binary data and metadata dict for the image.

    Performs a single round-trip: resolves the internal ObjectId
    from the files sub-collection, streams the binary data, and
    returns both the raw bytes and metadata dict in one call.

    Args:
        image_id: The stable image_id string assigned at creation.
        bucket: GridFS bucket prefix.

    Returns:
        tuple: (data: bytes, metadata: dict)

    Raises:
        KeyError: If no image with the given image_id is found.
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    # Resolve ObjectId and metadata in one query.
    files_coll = db[f"{bucket}.files"]
    doc = files_coll.find_one({"metadata.image_id": image_id})
    if doc is None:
        raise KeyError(
            "get_image_by_id: no image found with "
            f"image_id={image_id!r}"
        )
    with fs.open_download_stream(doc["_id"]) as grid_out:
        data = grid_out.read()
    return (data, doc.get("metadata", {}))


def get_image_metadata_by_field(
        field: str,
        value,
        bucket: str,
        ) -> list:
    """Return metadata dicts for images matching metadata.field==value.

    Args:
        field: Metadata field name to filter on.
        value: Value to match.
        bucket: GridFS bucket prefix.

    Returns:
        list of metadata dicts extracted from matching GridFS documents.
    """
    files_coll = db[f"{bucket}.files"]
    docs = list(files_coll.find({f"metadata.{field}": value}))
    return [doc.get("metadata", {}) for doc in docs]


def delete_image(image_id: str, bucket: str):
    """Delete the GridFS image identified by image_id.

    The internal ObjectId is resolved from the image_id metadata field
    rather than used directly; the public API always uses image_id.

    Args:
        image_id: The stable image_id string assigned at creation.
        bucket: GridFS bucket prefix.

    Raises:
        KeyError: If no image with the given image_id is found.
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    # Resolve internal ObjectId from image_id metadata field.
    files_coll = db[f"{bucket}.files"]
    doc = files_coll.find_one({"metadata.image_id": image_id})
    if doc is None:
        raise KeyError(
            f"delete_image: no image found with image_id={image_id!r}"
        )
    fs.delete(doc["_id"])


def delete_images_by_field(
        field: str,
        value,
        bucket: str,
        ) -> int:
    """Delete all GridFS images whose metadata.field matches value.

    Args:
        field: Metadata field name to match on.
        value: Value to match.
        bucket: GridFS bucket prefix.

    Returns:
        int: Count of images deleted.
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    files_coll = db[f"{bucket}.files"]
    # Collect all matching internal ObjectIds before deletion.
    docs = list(files_coll.find({f"metadata.{field}": value}))
    for doc in docs:
        fs.delete(doc["_id"])
    return len(docs)


def delete_images_by_image_id(
        image_ids: list,
        bucket: str,
        ) -> int:
    """Delete GridFS images for each image_id in the list.

    Args:
        image_ids: List of image_id strings to delete.
        bucket: GridFS bucket prefix.

    Returns:
        int: Count of images actually deleted (may be less than
            len(image_ids) if some were not found).
    """
    from gridfs import GridFSBucket
    fs = GridFSBucket(db, bucket_name=bucket)
    files_coll = db[f"{bucket}.files"]
    deleted = 0
    for image_id in image_ids:
        doc = files_coll.find_one({"metadata.image_id": image_id})
        if doc is not None:
            fs.delete(doc["_id"])
            deleted += 1
    return deleted

##############################################################################
# Trades


def get_trades_by_field(field: str,
                        values,
                        collection: str,
                        limit=0,
                        show_progress: bool = False,
                        *,
                        start_dt=None,
                        end_dt=None,
                        count_only: bool = False,
                        ):
    """Return stored trades matching the field and values provided.

    If values is a list, return trades matching any value in the list.
    Default limit=0 returns all matches, or set it to return only top X.
    Optional start_dt/end_dt restrict when trades opened, including both
    dates. Leave these unset to retrieve the full trade history.
    Set count_only=True to return the number of records the same call
    would return (an int, honoring limit) from a database count without
    fetching any records.
    """
    log.info(f"Retrieving trade records by {field}={values}, limit={limit}, "
             f"start_dt={start_dt}, end_dt={end_dt}, "
             f"count_only={count_only}")
    # Match either one value or any value in a list.
    query = {field: {"$in": values}} if isinstance(values, list) else {
        field: values,
    }

    # Apply open-date restrictions before fetching records from storage.
    dates = {}
    if start_dt is not None:
        dates["$gte"] = dt_to_epoch(start_dt)
    if end_dt is not None:
        dates["$lte"] = dt_to_epoch(end_dt)
    if (
        start_dt is not None and end_dt is not None
        and dates["$gte"] > dates["$lte"]
    ):
        log.critical(
            f"get_trades_by_field: start_dt={start_dt} exceeds "
            f"end_dt={end_dt}"
        )
        raise ValueError("Trade start_dt must not exceed end_dt")
    if dates:
        # Keep the original field match even when field is open_epoch.
        query = {"$and": [query, {"open_epoch": dates}]}
    if isinstance(values, list) and not values:
        log.info("Returning 0 trade records for an empty value list")
        return 0 if count_only else []

    c = db[collection]
    total = c.count_documents(query)
    if limit > 0:
        total = min(total, limit)
    if count_only:
        log.info(f"Returning count of {total} trade records")
        return total
    pbar = start_progbar(show_progress, total,
                         f"trade records fetched from {collection}")
    # Return trades in open-time order, keeping the existing sort behavior.
    cursor = c.find(query).sort(
        "open_epoch", pymongo.ASCENDING
    ).limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)
    log.info(f"Returning {len(result)} trade records")
    return result


def store_trades(trades: list,
                 collection: str,
                 ):
    """Store one or more trades in mongo using bulk operations.

    A Trade is identified by (ts_id, open_dt); storing a Trade with an
    identity that already exists replaces the stored Trade.
    """
    c = db[collection]

    if not trades:
        return []

    # Build upsert operations keyed on the Trade identity (ts_id, open_dt),
    # matching the unique index exactly.  A Trade with the same identity
    # replaces the stored one even when direction, name or version differ.
    operations = []
    for t in trades:
        if t.get("trade_id") is None or str(t.get("trade_id")).strip() == "":
            raise ValueError(
                "Cannot store trade record with empty trade_id "
                f"`{t.get('trade_id')}`. Bind ts_id first."
            )
        filter_doc = {
            "ts_id": t["ts_id"],
            "open_dt": t["open_dt"],
        }
        operations.append(ReplaceOne(filter_doc, t, upsert=True))

    # Execute as single bulk operation and return only confirmed successes.
    successful_indexes = set(range(len(trades)))
    try:
        c.bulk_write(operations, ordered=False)
    except BulkWriteError as err:
        details = err.details or {}
        failed_indexes = {
            we.get("index")
            for we in details.get("writeErrors", [])
            if isinstance(we.get("index"), int)
        }
        successful_indexes -= failed_indexes

        # Write concern errors make confirmation ambiguous. Be conservative.
        if details.get("writeConcernErrors"):
            log.error("store_trades encountered writeConcernErrors; "
                      "cannot confirm per-trade success")
            return []

    return [dict(trades[i])
            for i in range(len(trades))
            if i in successful_indexes]


def review_trades(symbol: str,
                  collection: str,
                  bt_id: str = None,
                  ts_id: str = None,
                  ):
    """Provides aggregate summary data about trades in mongo."""
    c = db[collection]
    match = {"symbol": symbol}
    group = {"_id": {"name": "$name"},
             "earliest_epoch": {"$min": "$open_epoch"},
             "latest_epoch": {"$max": "$open_epoch"},
             }
    if bt_id is not None:
        match["bt_id"] = bt_id
        group["_id"]["bt_id"] = "$bt_id"
    if ts_id is not None:
        match["ts_id"] = ts_id
        group["_id"]["ts_id"] = "$ts_id"
    group["count"] = {"$sum": 1}
    try:
        trades = list(c.aggregate([{"$match": match},
                                   {"$group": group}]))

        return trades
    # IndexError is raised if collection does not exist yet
    except IndexError:
        return None


def _build_trade_scope_query(bt_id: str = None,
                             ts_id: str = None,
                             excluded_ts_id_parts: list = None,
                             ) -> dict:
    """Return a trade query limited by bt_id / ts_id with ts_ids excluded.

    Trades whose ts_id contains any string in excluded_ts_id_parts are left
    out.  Callers add their own conditions on other fields.
    """
    query = {}
    if bt_id is not None:
        query["bt_id"] = bt_id
    if ts_id is not None:
        query["ts_id"] = ts_id
    if excluded_ts_id_parts:
        pattern = "|".join(re.escape(part) for part in excluded_ts_id_parts)
        query["ts_id"] = (
            {"$not": {"$regex": pattern}} if ts_id is None
            else {"$eq": ts_id, "$not": {"$regex": pattern}}
        )
    return query


def find_unclosed_trades(collection: str,
                         bt_id: str = None,
                         ts_id: str = None,
                         excluded_ts_id_parts: list = None,
                         ) -> list:
    """Return trade records (ts_id, open_dt, close_dt) with no close_dt.

    Optionally restricts to one bt_id or ts_id.  Trades whose ts_id
    contains any string in excluded_ts_id_parts are left out.  Only the
    matching records leave the database.
    """
    query = _build_trade_scope_query(bt_id, ts_id, excluded_ts_id_parts)
    query["close_dt"] = None
    projection = {"_id": 0, "ts_id": 1, "open_dt": 1, "close_dt": 1}
    return list(db[collection].find(query, projection))


def find_open_trades_with_close_dt(collection: str,
                                   bt_id: str = None,
                                   ts_id: str = None,
                                   excluded_ts_id_parts: list = None,
                                   ) -> list:
    """Return trade records (ts_id, open_dt, close_dt) flagged is_open that
    also have a close_dt.

    Scope and exclusions work as in find_unclosed_trades.
    """
    query = _build_trade_scope_query(bt_id, ts_id, excluded_ts_id_parts)
    query["is_open"] = True
    query["close_dt"] = {"$ne": None}
    projection = {"_id": 0, "ts_id": 1, "open_dt": 1, "close_dt": 1}
    return list(db[collection].find(query, projection))


def review_trade_latest_closes(collection: str,
                               bt_id: str = None,
                               ts_id: str = None,
                               excluded_ts_id_parts: list = None,
                               ) -> list:
    """Return the latest close_dt for each distinct trade opening.

    Considers closed trades only (close_dt set and is_open not True), grouped
    by symbol, trading_hours and open_dt.  Returns dicts with those keys plus
    ``latest_close_dt``.  Scope and exclusions work as in
    find_unclosed_trades.
    """
    match = _build_trade_scope_query(bt_id, ts_id, excluded_ts_id_parts)
    match["close_dt"] = {"$ne": None}
    match["is_open"] = {"$ne": True}
    group = {"_id": {"symbol": "$symbol",
                     "trading_hours": "$trading_hours",
                     "open_dt": "$open_dt"},
             "latest_close_dt": {"$max": "$close_dt"}}
    result = []
    for doc in db[collection].aggregate([{"$match": match},
                                         {"$group": group}],
                                        allowDiskUse=True):
        result.append({"symbol": doc["_id"]["symbol"],
                       "trading_hours": doc["_id"]["trading_hours"],
                       "open_dt": doc["_id"]["open_dt"],
                       "latest_close_dt": doc["latest_close_dt"]})
    return result


def find_trades_by_openings(collection: str,
                            openings: list,
                            bt_id: str = None,
                            ts_id: str = None,
                            excluded_ts_id_parts: list = None,
                            batch_size: int = 500,
                            ) -> list:
    """Return closed trade records for the given openings.

    Each opening is a dict with symbol, trading_hours and open_dt.  Records
    carry ts_id, open_dt, close_dt, symbol and trading_hours.  Scope and
    exclusions work as in find_unclosed_trades.
    """
    result = []
    projection = {"_id": 0, "ts_id": 1, "open_dt": 1, "close_dt": 1,
                  "symbol": 1, "trading_hours": 1}
    for start in range(0, len(openings), batch_size):
        query = _build_trade_scope_query(bt_id, ts_id, excluded_ts_id_parts)
        query["close_dt"] = {"$ne": None}
        query["is_open"] = {"$ne": True}
        query["$or"] = [{"symbol": o["symbol"],
                         "trading_hours": o["trading_hours"],
                         "open_dt": o["open_dt"]}
                        for o in openings[start:start + batch_size]]
        result.extend(db[collection].find(query, projection))
    return result


def count_autoclosed_trades_by_close_dt(collection: str,
                                        symbol: str,
                                        bt_id: str = None,
                                        ts_id: str = None,
                                        ) -> dict:
    """Return a dict of close_dt: trade count for early autoclosed trades.

    Considers trades of symbol tagged ``autoclosed`` whose close_dt is set
    and whose close time is not the regular 15:55:00 autoclose.  Optionally
    restricts to one bt_id or ts_id.
    """
    match = _build_trade_scope_query(bt_id, ts_id)
    match["symbol"] = symbol
    match["tags"] = "autoclosed"
    match["close_dt"] = {"$ne": None, "$not": {"$regex": " 15:55:00$"}}
    group = {"_id": "$close_dt", "count": {"$sum": 1}}
    return {doc["_id"]: doc["count"]
            for doc in db[collection].aggregate([{"$match": match},
                                                 {"$group": group}],
                                                allowDiskUse=True)}


def delete_trades_by_field(symbol: str,
                           field: str,
                           value,
                           collection: str,
                           ):
    """Delete all trade records with 'field' matching 'value'.

    Typically used to delete by name, ts_id, or bt_id fields.

    Example to delete all trade records with name=="DELETEME":
    delete_trades_by_field(symbol="ES", field="name",
    value="DELETEME")
    """
    c = db[collection]
    result = c.delete_many({field: value})

    return result


def delete_trades(trades: list,
                  collection: str,
                  ):
    """Delete trades from mongo using open_dt, ts_id, and symbol as keys.
    """
    c = db[collection]
    result = []
    for t in trades:
        r = c.find_one_and_delete({"open_dt": t["open_dt"],
                                   "ts_id": t["ts_id"],
                                   "symbol": t["symbol"],
                                   })
        result.append(r)

    return result


##############################################################################
# TradeSeries

def get_tradeseries_by_field(field: str,
                             value,
                             collection: str,
                             limit=0,
                             show_progress: bool = False,
                             trade_series_ids=None,
                             ):
    """Return TradeSeries records matching field=value and optional IDs.

    An empty or omitted trade_series_ids list does not restrict results.
    """
    c = db[collection]
    query = {field: value}
    if trade_series_ids:
        query = {"$and": [
            query, {"ts_id": {"$in": trade_series_ids}},
        ]}
    total = c.count_documents(query)
    if limit > 0:
        total = min(total, limit)
    pbar = start_progbar(show_progress, total,
                         "tradeseries records fetched from "
                         f"{collection}")
    cursor = c.find(query).limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def store_tradeseries(series: dict,
                      collection: str,
                      ):
    """Store one TradeSeries object in mongo."""
    c = db[collection]
    result = c.find_one_and_replace({"ts_id": series["ts_id"]},
                                    series,
                                    new=True,
                                    upsert=True,
                                    )

    return result


def review_tradeseries(symbol: str,
                       collection: str,
                       bt_id: str,
                       ):
    """Provides aggregate summary data about tradeseries in mongo."""
    c = db[collection]
    match = {"symbol": symbol}
    group = {"_id": {"name": "$name", "bt_id": "$bt_id"},
             "earliest_start": {"$min": "$start_dt"},
             "latest_end": {"$max": "$end_dt"},
             }
    if bt_id is not None:
        match["bt_id"] = bt_id
    group["count"] = {"$sum": 1}
    try:
        tradeseries = list(c.aggregate([{"$match": match},
                                        {"$group": group}]))
    # IndexError is raised if collection does not exist yet
    except IndexError:
        return None
    else:
        return tradeseries


def delete_tradeseries_by_field(symbol: str,
                                field: str,
                                value,
                                collection: str,
                                ):
    """Delete all tradeseries records in mongo with 'field' matching 'value'.

    Typically used to delete by ts_id, or bt_id fields.
    """
    c = db[collection]
    result = c.delete_many({field: value})

    return result


def delete_tradeseries(ts_ids: list,
                       collection: str,
                       ):
    """Delete tradeseries from mongo using ts_id as the identifying field.
    """
    c = db[collection]
    result = []
    for ts_id in ts_ids:
        r = c.find_one_and_delete({"ts_id": ts_id})
        result.append(r)

    return result


##############################################################################
# Backtests


def get_backtests_by_field(field: str,
                           value,
                           collection: str,
                           limit=0,
                           show_progress: bool = False,
                           ):
    """Returns a list of Backtest() matching the field=value provided."""
    c = db[collection]
    total = c.count_documents({field: value})
    if limit > 0:
        total = min(total, limit)
    pbar = start_progbar(show_progress, total,
                         "backtest records fetched from "
                         f"{collection}")
    cursor = c.find({field: value}).limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def store_backtest(backtest: dict,
                   collection: str,
                   ):
    """Store one Backtest object in mongo."""
    c = db[collection]
    result = c.find_one_and_replace({"bt_id": backtest["bt_id"]},
                                    backtest,
                                    new=True,
                                    upsert=True,
                                    )
    return result


def review_backtests(symbol: str,
                     collection: str,
                     ):
    """Provides aggregate summary data about backtests in mongo."""
    c = db[collection]
    match = {"symbol": symbol}
    group = {"_id": {"name": "$name", "bt_id": "$bt_id"},
             "earliest_start": {"$min": "$start_dt"},
             "latest_end": {"$max": "$end_dt"},
             }
    group["count"] = {"$sum": 1}
    try:
        backtests = list(c.aggregate([{"$match": match},
                                      {"$group": group}]))

        return backtests
    # IndexError is raised if collection does not exist yet
    except IndexError:
        return None


def delete_backtests_by_field(symbol: str,
                              field: str,
                              value,
                              collection: str,
                              ):
    """Delete all backtests records in mongo with 'field' matching 'value'.

    Typically used to delete by bt_id field.
    """
    c = db[collection]
    result = c.delete_many({field: value})

    return result


def delete_backtests(bt_ids: list,
                     collection: str,
                     ):
    """Delete backtests from mongo using bt_id as the identifying field.
    """
    c = db[collection]
    result = []
    for bt_id in bt_ids:
        r = c.find_one_and_delete({"bt_id": bt_id})
        result.append(r)

    return result


##############################################################################
# TradePlans
def get_tradeplans_by_field(field: str,
                            value,
                            collection: str,
                            limit=0,
                            show_progress: bool = False,
                            ):
    """Return TradePlan dicts matching the field=value provided."""
    c = db[collection]
    total = c.count_documents({field: value})
    if limit > 0:
        total = min(total, limit)
    pbar = start_progbar(show_progress, total,
                         "tradeplan records fetched from "
                         f"{collection}")
    cursor = c.find({field: value}).limit(limit)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


def store_tradeplan(tradeplan: dict,
                    collection: str,
                    ):
    """Store one TradePlan dict in mongo, upserted by tp_id."""
    c = db[collection]
    result = c.find_one_and_replace({"tp_id": tradeplan["tp_id"]},
                                    tradeplan,
                                    new=True,
                                    upsert=True,
                                    )

    return result


def delete_tradeplans_by_field(field: str,
                               value,
                               collection: str,
                               ):
    """Delete all tradeplan records with 'field' matching 'value'."""
    c = db[collection]
    result = c.delete_many({field: value})

    return result


def delete_tradeplans(tp_ids: list,
                      collection: str,
                      ):
    """Delete tradeplans from mongo using tp_id as identifying field."""
    c = db[collection]
    result = []
    for tp_id in tp_ids:
        r = c.find_one_and_delete({"tp_id": tp_id})
        result.append(r)

    return result


##############################################################################
# Candles

def store_candle(c_datetime,
                 c_timeframe: str,
                 c_open: float,
                 c_high: float,
                 c_low: float,
                 c_close: float,
                 c_volume: int,
                 c_symbol: str,
                 c_epoch: int,
                 c_date: str,
                 c_time: str,
                 name: str,
                 ):
    """Stores a single candle object in mongo.

    Overwrites if it exists.
    """
    valid_timeframe(c_timeframe)
    collection = f"candles_{c_symbol}_{c_timeframe}"
    c_dt = dt_as_str(c_datetime)
    candle_doc = {"c_datetime": c_dt,
                  "c_timeframe": c_timeframe,
                  "c_open": c_open,
                  "c_high": c_high,
                  "c_low": c_low,
                  "c_close": c_close,
                  "c_volume": c_volume,
                  "c_symbol": c_symbol,
                  "c_epoch": c_epoch,
                  "c_date": c_date,
                  "c_time": c_time,
                  "name": name,
                  }
    c = db[collection]
    result = c.find_one_and_replace({"c_datetime": c_dt},
                                    candle_doc,
                                    new=True,
                                    upsert=True,
                                    )
    return result


def get_candles(start_epoch: int,
                end_epoch: int,
                timeframe: str,
                symbol: str,
                show_progress: bool = False,
                ):
    """Return candle docs within the given start and end epochs, inclusive.
    """
    c = db[f"candles_{symbol}_{timeframe}"]
    candle_filter = {
        "$and": [
            {"c_epoch": {"$gte": start_epoch}},
            {"c_epoch": {"$lte": end_epoch}},
        ]
    }
    total = c.count_documents(candle_filter)
    pbar = start_progbar(show_progress, total,
                         f"{symbol} {timeframe} candles fetched")
    cursor = c.find(candle_filter).sort("c_epoch", pymongo.ASCENDING)
    result = []
    for i, doc in enumerate(cursor, start=1):
        result.append(doc)
        update_progbar(pbar, i, total)
    finish_progbar(pbar)

    return result


LEAN_CANDLE_FIELDS = ("c_datetime", "c_epoch", "c_open", "c_high", "c_low",
                      "c_close")


def get_candle_datetimes(start_epoch: int,
                         end_epoch: int,
                         timeframe: str,
                         symbol: str,
                         ):
    """Return the c_datetime strings of candles within the epochs, inclusive.

    Only the c_datetime and c_epoch fields are read, so the query is answered
    from the (c_datetime, c_epoch) index without loading candle documents.
    Order is not guaranteed.  Stored c_datetime values are returned as they
    are; store_candle() writes them in the canonical string format.
    """
    c = db[f"candles_{symbol}_{timeframe}"]
    candle_filter = {
        "$and": [
            {"c_epoch": {"$gte": start_epoch}},
            {"c_epoch": {"$lte": end_epoch}},
        ]
    }
    cursor = c.find(candle_filter, {"c_datetime": 1, "c_epoch": 1, "_id": 0})

    return [doc["c_datetime"] for doc in cursor]


def stream_lean_candle_docs(start_epoch: int,
                            end_epoch: int,
                            timeframe: str,
                            symbol: str,
                            ):
    """Yield candle docs holding only LEAN_CANDLE_FIELDS, one at a time.

    Docs cover the given start and end epochs inclusive, in ascending
    c_epoch order.  Unlike get_candles() nothing is collected into a list,
    so callers can convert each doc and let it go.
    """
    c = db[f"candles_{symbol}_{timeframe}"]
    candle_filter = {
        "$and": [
            {"c_epoch": {"$gte": start_epoch}},
            {"c_epoch": {"$lte": end_epoch}},
        ]
    }
    projection = {field: 1 for field in LEAN_CANDLE_FIELDS}
    projection["_id"] = 0
    cursor = c.find(candle_filter, projection)
    yield from cursor.sort("c_epoch", pymongo.ASCENDING)


def review_candles(timeframe: str,
                   symbol: str,
                   ):
    """Provides aggregate summary data about candles in central storage."""
    c = db[f"candles_{symbol}_{timeframe}"]
    try:
        epochs = list(c.aggregate([{"$group": {"_id": "null",
                      "earliest_epoch": {"$min": "$c_epoch"},
                      "latest_epoch": {"$max": "$c_epoch"}}}]))[0]
    # IndexError is raised if collection does not exist yet
    except IndexError:
        return None
    else:
        earliest_epoch = dt_from_epoch(epochs['earliest_epoch'])
        earliest_dt = dt_as_str(earliest_epoch)
        latest_epoch = dt_from_epoch(epochs['latest_epoch'])
        latest_dt = dt_as_str(latest_epoch)
        count = c.count_documents({})
        result = {"earliest_dt": earliest_dt, "latest_dt": latest_dt,
                  "latest_dt": latest_dt, "latest_dt": latest_dt,
                  "timeframe": timeframe, "count": count,
                  }

        return result


def delete_candles(timeframe: str,
                   symbol: str,
                   earliest_dt: str,
                   latest_dt: str,
                   ):
    """Delete candles from mongo for a specific datetime range."""
    c = db[f"candles_{symbol}_{timeframe}"]
    if earliest_dt is None:
        earliest_dt = "1970-01-01 00:00:00"
    if latest_dt is None:
        latest_dt = dt_as_str(dt.now())
    start_epoch = dt_to_epoch(earliest_dt)
    end_epoch = dt_to_epoch(latest_dt)
    result = c.delete_many({"$and": [{"c_epoch": {"$gte": start_epoch}},
                                     {"c_epoch": {"$lte": end_epoch}},
                                     ]})

    return result


def delete_candles_by_field(symbol: str,
                            timeframe: str,
                            field: str,
                            value,
                            ):
    """Delete all candles from mongo with 'field' matching 'value'.

    Typically used to delete by name or other identifying fields.

    Example to delete all candles with name=="DELETEME"::

        delete_candles_by_field(symbol="ES", timeframe="1m",
                                field="name", value="DELETEME")
    """
    c = db[f"candles_{symbol}_{timeframe}"]
    result = c.delete_many({field: value})

    return result


##############################################################################
# Indicators
def list_indicators(meta_collection: str):
    """Lists all available indicators in mongo based on metadata."""
    c = db[meta_collection]
    result = c.find()

    return list(result)


def get_indicators_by_name(name: str, meta_collection: str):
    """Return raw meta docs for all indicators with the given name."""
    c = db[meta_collection]
    result = c.find({"name": name})
    return list(result)


def get_indicator_datapoints(ind_id: str,
                             dp_collection: str,
                             earliest_dt: str = None,
                             latest_dt: str = None,
                             ):
    """Return datapoints for ind_id within earliest_dt to latest_dt, sorted.

    Range is inclusive of both endpoints.
    """
    if earliest_dt is None:
        earliest_epoch = 0
    else:
        earliest_epoch = dt_to_epoch(earliest_dt)
    if latest_dt is None:
        latest_epoch = dt_to_epoch(dt.now())
    else:
        latest_epoch = dt_to_epoch(latest_dt)
    c = db[dp_collection]
    result = c.find({"$and": [{"ind_id": ind_id},
                              {"epoch": {"$gte": earliest_epoch}},
                              {"epoch": {"$lte": latest_epoch}},
                              ]})

    return list(result)


def store_indicator_datapoints(datapoints: list,
                               collection: str,
                               ):
    """Store one or more IndicatorDatapoint objects in mongo."""
    c = db[collection]
    result = []
    for d in datapoints:
        r = c.find_one_and_replace({"ind_id": d["ind_id"],
                                    "dt": d["dt"],
                                    "epoch": d["epoch"],
                                    },
                                   d,
                                   new=True,
                                   upsert=True,
                                   )
        result.append(r)

    return result


def review_indicators(meta_collection: str,
                      dp_collection: str,
                      ):
    """Return a more detailed overview of indicators in storage."""
    meta = list_indicators(meta_collection=meta_collection)
    result = {"meta_docs": meta, "datapoints": []}
    c = db[dp_collection]
    try:
        dps = c.aggregate([{"$group": {"_id": "$ind_id",
                                       "earliest_epoch": {"$min": "$epoch"},
                                       "latest_epoch": {"$max": "$epoch"},
                                       "count": {"$sum": 1},
                                       }}])
    # IndexError is raised if collection does not exist yet
    except IndexError:
        this = None
    else:
        for i in list(dps):
            ind_id = i['_id']
            earliest_epoch = dt_from_epoch(i['earliest_epoch'])
            earliest_dt = dt_as_str(earliest_epoch)
            latest_epoch = dt_from_epoch(i['latest_epoch'])
            latest_dt = dt_as_str(latest_epoch)
            count = i['count']
            this = {"ind_id": ind_id, "count": count,
                    "earliest_dt": earliest_dt, "latest_dt": latest_dt,
                    "latest_dt": latest_dt, "latest_dt": latest_dt,
                    }
            result["datapoints"].append(this)

    return result


def get_indicator(ind_id: str,
                  meta_collection: str,
                  autoload_datapoints: bool,
                  ):
    """Returns an indicator based on ind_id."""
    c = db[meta_collection]
    result = c.find({"ind_id": ind_id},
                    )

    return list(result)


def store_indicator(indicator: dict,
                    meta_collection: str,
                    ):
    """Store indicator meta in mongo."""
    c = db[meta_collection]
    # upsert=True updates existing or creates new if not found
    result = c.find_one_and_replace({"ind_id": indicator["ind_id"]},
                                    indicator,
                                    new=True,
                                    upsert=True,
                                    )

    return result


def delete_indicator(ind_id: str,
                     meta_collection: str,
                     dp_collection: str,
                     ):
    """Remove an indicator and all its datapoints from storage by ind_id.
    """
    c = db[meta_collection]
    result_meta = c.delete_many({"ind_id": ind_id})
    c = db[dp_collection]
    result_datapoints = c.delete_many({"ind_id": ind_id})

    return {"meta": result_meta,
            "datapoints": result_datapoints,
            }


##############################################################################
# Events
def store_event(start_dt,
                end_dt,
                symbol: str,
                category: str,
                tags: list,
                notes: str,
                start_epoch: int,
                end_epoch: int,
                name: str,
                ):
    """Write a single Event() to mongo."""
    event_doc = {"start_dt": dt_as_str(start_dt),
                 "end_dt": dt_as_str(end_dt),
                 "category": category,
                 "tags": tags,
                 "notes": notes,
                 "start_epoch": start_epoch,
                 "end_epoch": end_epoch,
                 "name": name,
                 }
    collection = f"events_{symbol}"
    c = db[collection]
    result = c.find_one_and_replace({"start_dt": event_doc["start_dt"],
                                     "category": event_doc["category"]},
                                    event_doc,
                                    new=True,
                                    upsert=True,
                                    )

    return result


def delete_events_by_field(symbol: str,
                           field: str,
                           value,
                           ):
    """Delete all events from mongo for a symbol with 'field' matching 'value'.

    Typically used to delete by name or category fields.

    Example to delete all events with name=="DELETEME":
    delete_events_by_field(symbol="ES", field="name", value="DELETEME")
    """
    c = db[f"events_{symbol}"]
    result = c.delete_many({field: value})

    return result


def get_events(symbol: str,
               start_epoch: int,
               end_epoch: int,
               categories: list = None,
               tags: list = None,
               ):
    """Return events starting within the given start and end epochs, inclusive.

    Note: events that end after end_epoch are included so long as they
    start before or on it.
    """
    c = db[f"events_{symbol}"]
    events = list(c.find({"$and": [{"start_epoch": {"$gte": start_epoch}},
                         {"start_epoch": {"$lte": end_epoch}}]}))
    if categories is not None:
        filtered_by_cat = []
        for e in events:
            if e["category"] in categories:
                filtered_by_cat.append(e)
    else:
        filtered_by_cat = events

    if tags is not None:
        filtered_by_tag = []
        for e in filtered_by_cat:
            for t in tags:
                if t in e["tags"]:
                    filtered_by_tag.append(e)
                    break
    else:
        filtered_by_tag = filtered_by_cat

    result = filtered_by_tag

    return result
