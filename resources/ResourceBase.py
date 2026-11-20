import json
import logging
from urllib.parse import unquote

from flask.views import MethodView

from db import DB
from flask import Response, make_response, request


class ResourceBase(MethodView):
    init_every_request = False

    def __init__(self, db: DB, resource_name: str):
        self.resource_name = resource_name
        self.db = db

    def get(self, resource_id: str) -> Response:
        result = self.db.query_document_by_id(self.resource_name, resource_id)
        logging.info(result)
        return make_response(result, result["statusCode"])

    def delete(self, resource_id: str) -> Response:
        result = self.db.delete_document_by_id(self.resource_name, resource_id)
        logging.info(result)
        return make_response(result, result["statusCode"])

    # resource_id is just included here to match the method signature of the
    # other methods; db.upsert_document uses the _id field in the data
    def put(self, resource_id: str) -> Response:
        data = request.get_json()
        if data is None:
            return make_response({"error": "No JSON data provided"}, 400)
        result = self.db.upsert_document(self.resource_name, data)
        logging.info(result)
        return make_response(result, result["statusCode"])


class ResourceListBase(MethodView):
    init_every_request = False

    def __init__(self, db: DB, resource_name: str):
        self.resource_name = resource_name
        self.db = db

    def get(self) -> Response:
        page_number = request.args.get("page", default=0, type=int)
        sort_by = request.args.get("sortBy", default="", type=str)

        query_param = request.args.get("query")
        parsed_query = json.loads(unquote(query_param)) if query_param else None

        result = self.db.query_collection(self.resource_name, page_number, parsed_query, sort_by=sort_by)
        logging.info(result)
        return make_response(result, result["statusCode"])

    def put(self) -> Response:
        data = request.get_json()
        if data is None:
            return make_response({"error": "No JSON data provided"}, 400)
        result = self.db.upsert_document(self.resource_name, data)
        logging.info(result)
        return make_response(result, result["statusCode"])
