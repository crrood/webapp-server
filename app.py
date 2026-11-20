import json
import logging
import os

from db import DB
from flask import Flask, make_response
from resources.ResourceBase import ResourceBase, ResourceListBase

app = Flask(__name__)
db = DB()

logging.basicConfig(level=os.environ.get("LOGLEVEL", "INFO"))

# add REST resources
def register_resource(db: DB, name: str) -> None:
    item = ResourceBase.as_view(f"{name}-item", db, name)
    collection = ResourceListBase.as_view(f"{name}-collection", db, name)
    app.add_url_rule(f"/{name}/<string:resource_id>", view_func=item)
    app.add_url_rule(f"/{name}", view_func=collection)

# config is mounted by docker compose
with open("/config/resources.json", "r") as resource_file:
    resources = json.load(resource_file)
    for resource_name in resources:
        register_resource(db, resource_name)

# landing page
@app.route("/", methods=["GET"])
def landing_page():
    return make_response("Server is up and running!")


# test DB
if os.environ.get("ENV") == "dev":
    @app.route("/testDB", methods=["GET"])
    def test_db():
        return make_response(db.test_db())


# nuke all DB entries and replace with test data
if os.environ.get("ENV") == "dev":
    @app.route("/resetDB", methods=["POST"])
    def reset_db():
        logging.warning("resetting DB")
        return make_response(db.reset())


if __name__ == "__main__":
    app.run(debug=True)
