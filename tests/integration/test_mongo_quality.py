import pytest
from pymongo import MongoClient

from scripts.mongo_projection import MONGO_DB, MONGO_URI
from scripts.quality_report import build_report
from scripts.reconcile import TOPICS, cdc_state, postgres_state

pytestmark = pytest.mark.integration


def test_source_to_mongo_and_detect_corruption():
    source = {table: postgres_state(table) for table in TOPICS.values()}
    raw = {table: cdc_state(topic, table) for topic, table in TOPICS.items()}
    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
        db = client[MONGO_DB]

        def report():
            target = {t: list(db[t].find({}, {"_id": 0})) for t in TOPICS.values()}
            return build_report(source, target, raw)

        assert report()["passed"]
        order = db.orders.find_one()
        assert order is not None
        try:
            db.orders.update_one({"_id": order["_id"]}, {"$set": {"amount": "0.01"}})
            result = report()
            assert not result["passed"]
            assert any(i["column"] == "amount" for i in result["tables"]["orders"]["issues"])
        finally:
            db.orders.replace_one({"_id": order["_id"]}, order)
        assert report()["passed"]
