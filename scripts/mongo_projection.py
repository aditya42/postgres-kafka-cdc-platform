"""Rebuild dedicated Mongo demo collections from CDC lake; safe to rerun."""
from __future__ import annotations

import os

from pymongo import MongoClient, ReplaceOne
from pymongo.write_concern import WriteConcern

from scripts.reconcile import TOPICS, cdc_state

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cdc_projection")


def project():
    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
        db = client[MONGO_DB]
        for topic, table in TOPICS.items():
            rows = cdc_state(topic, table)
            collection = db.get_collection(table, write_concern=WriteConcern(w="majority"))
            # Replace by CDC business key; remove keys deleted upstream.
            if rows:
                collection.bulk_write(
                    [ReplaceOne({"_id": row["id"]}, dict(row, _id=row["id"]), upsert=True)
                     for row in rows], ordered=True,
                )
            collection.delete_many({"_id": {"$nin": [row["id"] for row in rows]}})
            print(f"Projected {len(rows)} CDC rows to MongoDB {table}")


if __name__ == "__main__":
    project()
