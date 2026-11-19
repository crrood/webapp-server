import json
import logging
import os
import traceback
from datetime import datetime
from typing import Any, Required, NotRequired, TypedDict
from zoneinfo import ZoneInfo

from bson import ObjectId, json_util
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database


class ResponseType(TypedDict):
        success: Required[bool]
        statusCode: Required[int] # HTTP status code
        data: NotRequired[list[dict[str, Any]]] # always present if sucess = true
        errorMessage: NotRequired[str] # error message, if relevant
        id: NotRequired[str] # convenience holder for the resource id
        updatedExisting: NotRequired[bool] # true if the document was updated, false if it was inserted

class DB:

    DATABASE = "mongoDatabase"
    ITEMS_PER_PAGE = 100

    def __init__(self):
        self.client = self.__get_client()

    # connect to DB
    def __get_client(self) -> MongoClient[dict[str, Any]]:
        mongodb_username = os.environ.get("MONGO_INITDB_ROOT_USERNAME")
        mongodb_password = os.environ.get("MONGO_INITDB_ROOT_PASSWORD")
        mongodb_connstring = f"mongodb://{mongodb_username}:{mongodb_password}@mongodb"
        client: MongoClient[dict[str, Any]] = MongoClient(mongodb_connstring)
        return client

    def __get_database(self) -> Database[dict[str, Any]]:
        return self.client[DB.DATABASE]

    def __get_collection(self, collection: str) -> Collection[dict[str, Any]]:
        return self.__get_database()[collection]

    def query_collection(
        self, collection: str, page_number: int, query: object = {}, sort_by: str = ""
    ) -> ResponseType:
        """Query ITEMS_PER_PAGE documents from a collection, offset by page_number

        Parameters:
        collection (string): Name of the db collection
        page_number (int): Offset to query from, 0-indexed
        query (object): Query to filter the results
        sort_by (string, optional): Field to sort by descending

        Returns:
        (Response): Body is an array of JSON documents
        """
        logging.info(f"query_collection in {collection}")
        if query != {}:
            logging.info(f"query: {query}")

        client = self.__get_collection(collection)

        offset = page_number * DB.ITEMS_PER_PAGE
        sort_args = [(sort_by, -1)] if sort_by else None
        results = client.find(
            limit=DB.ITEMS_PER_PAGE,
            skip=offset,
            filter=query,
            sort=sort_args
        )

        result_array: list[dict[str, Any]] = []
        for result in results:
            result_array.append(json.loads(json_util.dumps(result)))

        response_object: ResponseType = {
            "success": True,
            "statusCode": 200,
            "data": result_array
        }
        return response_object

    def query_document_by_id(self, collection: str, id: str) -> ResponseType:
        """Query a document from the database using an _id value

        Parameters:
        collection (string): Name of the db collection
        id (string): ID of the document - must convert to an ObjectId

        Returns:
        (Response): JSON dump of document OR error string
        """
        logging.info(f"query_document_by_id in {collection} with id {id}")

        client = self.__get_collection(collection)
        response_object: ResponseType
        try:
            object_id = self.__convert_to_oid(id)
        except:
            response_object = {
                "success": False,
                "statusCode": 422,
                "errorMessage": f"Could not convert {id} to ObjectId"
            }
            return response_object

        data = client.find_one({"_id": object_id})

        if data != None:
            response_object = {
                "success": True,
                "statusCode": 200,
                "data": [json.loads(json_util.dumps(data))],
            }
        else:
            response_object = {
                "success": False,
                "statusCode": 404,
                "errorMessage": f"id {id} not found in {collection}"
            }

        return response_object

    def upsert_document(self, collection: str, data: dict[str, Any]) -> ResponseType:
        """Upsert a document in the database. Replaces the document completely if it
        exists. If "_id" is present in the object, assumed to be an update
        operation. If "_id" is not present, assumed to be an insert operation.

        Parameters:
        collection (string): Name of the db collection
        data (dict): JSON document to be upserted

        Returns:
        (Response): Status message
        """
        logging.info(f"upsert_document into {collection}")
        logging.info(data)
        if "_id" in data:
            query_response = self.query_document_by_id(collection, data["_id"])
            if query_response["statusCode"] == 200:
                return self.__update_document(collection, data)
            else:
                return query_response
        else:
            return self.__insert_document(collection, data)

    def __update_document(self, collection: str, data: dict[str, Any]) -> ResponseType:
        """Update a document in the database. Throws an error if it
        doesn't already exist.

        Parameters:
        collection (string): Name of the db collection
        data (dict): JSON document to be updated

        Returns:
        (Response): Status message
        """
        logging.info(f"update_document in {collection}")
        logging.info(data)

        id = data.pop("_id", None)
        client = self.__get_collection(collection)

        response_object: ResponseType
        try:
            if not id:
                raise Exception
            object_id = self.__convert_to_oid(id)
        except:
            response_object = {
                "success": False,
                "statusCode": 422,
                "errorMessage": f"Could not convert {id} to ObjectId",
            }
            return response_object

        # remove metadata from the data object so createdAt doesn't get overwritten
        if "metadata" in data:
            data.pop("metadata")
        current_time = datetime.now(ZoneInfo("America/Los_Angeles")).isoformat()

        result = client.update_one(
            {"_id": object_id},
            {"$set": {**data, "metadata.updatedAt": current_time}},
        )
        raw_result = dict(result.raw_result) if result.raw_result else None

        if result.matched_count == 0 or not raw_result:
            # upstream error checking should catch this case
            response_object = {
                "success": False,
                "statusCode": 404,
                "errorMessage": f"document with id {id} not found",
            }
        elif result.matched_count == 1 and result.raw_result:
            response_object = {
                "success": True,
                "statusCode": 200,
                "data": [raw_result],
                "id": str(id),
                "updatedExisting": True,
            }
        elif result.matched_count > 1:
            # MongoDB should not allow this case
            response_object = {
                "success": False,
                "statusCode": 404,
                "errorMessage": f"too many documents matched id {id}",
            }
        elif result.modified_count == 0:
            response_object = {
                "success": False,
                "statusCode": 500,
                "errorMessage": f"document with id {id} not updated",
            }
        else:
            # Fallback case to ensure variables are always defined
            response_object = {
                "success": False,
                "statusCode": 500,
                "errorMessage": f"unexpected result for document with id {id}",
            }

        return response_object

    def __insert_document(self, collection: str, data: dict[str, Any]) -> ResponseType:
        """Insert a document into the database.

        Parameters:
        collection (string): Name of the db collection
        data (dict): JSON document to be inserted

        Returns:
        (Response): Status message
        """
        logging.info(f"insert_document in {collection}")
        logging.info(data)

        data["metadata"] = {
            "createdAt": datetime.now(ZoneInfo("America/Los_Angeles")).isoformat(),
            "updatedAt": datetime.now(ZoneInfo("America/Los_Angeles")).isoformat(),
        }

        client = self.__get_collection(collection)
        result = client.insert_one(data)

        response_object: ResponseType = {
            "success": True,
            "statusCode": 200,
            "data": [json.loads(json_util.dumps(data))],
            "id": str(result.inserted_id),
            "updatedExisting": False,
        }

        return response_object

    def delete_document_by_id(self, collection: str, id: str) -> ResponseType:
        """Delete a document from the database

        Parameters:
        collection (string): Name of the db collection
        id (string): ID of the document - must convert to an ObjectId

        Returns:
        (Response): Status message
        """
        logging.info(f"delete_document_by_id in {collection} with id {id}")

        client = self.__get_collection(collection)
        response_object: ResponseType
        try:
            object_id = self.__convert_to_oid(id)
        except:
            response_object = {
                "success": False,
                "statusCode": 422,
                "errorMessage": f"Could not convert {id} to ObjectId",
            }
            return response_object

        result = client.delete_one({"_id": object_id})

        if result.deleted_count > 0:
            response_object = {
                "success": True,
                "statusCode": 200,
                "errorMessage": f"deleted document with id {id}",
                "id": str(id),
            }
        else:
            response_object = {
                "success": False,
                "statusCode": 404,
                "errorMessage": f"document with id {id} not found",
            }

        return response_object

    def reset(self) -> ResponseType:
        """Drop the DB and refill with test data from resources.json"""
        logging.info("resetting DB")
        self.client.drop_database(DB.DATABASE)

        with open("/config/resources.json") as f:
            sample_data = json.load(f)

        response_data: list[dict[str, Any]] = []
        response_object: ResponseType
        for resource in sample_data:
            for i in range(len(sample_data[resource])):
                upsert_result = self.upsert_document(resource, sample_data[resource][i])
                if upsert_result["statusCode"] != 200:
                    response_object = {
                        "success": False,
                        "statusCode": 500,
                        "errorMessage": f"{upsert_result}"
                    }
                    return response_object
                elif "data" in upsert_result:
                    response_data.append(upsert_result["data"][0])

        response_object = {
            "success": True,
            "statusCode": 200,
            "data": response_data
        }
        return response_object

    def test_db(self):
        """Inserts a document, queries the collection, queries the document,
        updates the document, and deletes the document"""
        collection = "test_collection"
        operations: list[str] = []
        log: list[str] = []
        
        response: ResponseType
        test_data: dict[str, Any]
        new_test_data: dict[str, Any]

        try:
            # insert the document
            operations.append("insert")
            test_data = {"name": "test", "value": 42}
            response = self.upsert_document(collection, test_data)
            if "data" not in response:
                raise ValueError(f"no data in response: {response}")
            if response["statusCode"] != 200:
                raise ValueError(f"upsert failed: {response}")
            if response["success"] != True:
                raise ValueError(f"upsert failed: {response}")
            if "id" not in response:
                raise ValueError(f"no id in response: {response}")
            id = response["id"]
            log.append(f"upsert_document succeeded: {response}")

            # query the collection
            operations.append("query collection")
            response = self.query_collection(collection, 0)
            if response["statusCode"] != 200:
                raise ValueError(f"query collection failed: {response}")
            if "data" not in response:
                f"data not present in response"
            if "data" not in response:
                raise ValueError(f"no data in response: {response}")
            if len(response["data"]) == 0:
                raise ValueError(f"query collection failed: no results: {response}")
            if response["data"][0]["value"] != 42:
                raise ValueError(
                    f"query collection failed: wrong data: {response["data"]}"
                )
            log.append(f"query_collection succeeded: {response}")

            # query the document
            operations.append("query document")
            response = self.query_document_by_id(collection, id)
            if "data" not in response:
                raise ValueError(f"no data in response: {response}")
            if response["statusCode"] != 200:
                raise ValueError(f"query document failed: {response["data"]}")
            if response["data"][0]["value"] != 42:
                raise ValueError(f"query document failed: wrong data: {response["data"]}")
            if "metadata" not in response["data"][0]:
                raise ValueError(f"query document failed: metadata is null: {response["data"]}")
            log.append(f"query_document_by_id succeeded: {response}")

            # insert the same document again
            operations.append("insert again")
            response = self.upsert_document(collection, test_data)
            if "data" not in response:
                raise ValueError(f"no data in response: {response}")
            data = response["data"]
            if response["statusCode"] != 200:
                raise ValueError(f"upsert failed: {response["data"]}")
            if response["success"] != True:
                raise ValueError(f"upsert failed: {response["data"]}")
            if "id" not in response:
                raise ValueError(f"no id in response: {response}")
            if response["id"] != id:
                raise ValueError(f"upsert failed: wrong id: {response["data"]}")
            log.append(f"upsert_document succeeded: {response}")

            # update the document
            operations.append("update")
            new_test_data = {
                "name": "test",
                "value": 43,
                "_id": self.__convert_to_oid(id),
            }
            response = self.upsert_document(
                collection,
                new_test_data,
            )
            if response["success"] != True:
                raise ValueError(f"upsert failed: {response}")
            log.append(f"upsert_document succeeded: {response}")

            # query the updated document
            operations.append("query updated")
            response = self.query_document_by_id(collection, id)
            if "data" not in response:
                raise ValueError(f"no data in response: {response}")
            if response["statusCode"] != 200:
                raise ValueError(f"update failed: {response["data"]}")
            data = response["data"][0]
            if response["statusCode"] != 200:
                raise ValueError(f"query document after update failed: {response}")
            if data["value"] != 43:
                raise ValueError(f"query document after update failed: wrong data: {response["data"]}")
            if "metadata" not in data:
                raise ValueError(f"query document after update failed: metadata is null: {response["data"]}")
            if "createdAt" not in data["metadata"]:
                raise ValueError(f"query document after update failed: createdAt is null: {response["data"]}")
            if "updatedAt" not in data["metadata"]:
                raise ValueError(f"query document after update failed: updatedAt is null: {response["data"]}")
            if (
                data["metadata"]["createdAt"]
                > data["metadata"]["updatedAt"]
            ):
                raise ValueError(f"query document after update failed: createdAt not before updatedAt: {response["data"]}")
            log.append(f"query_document_by_id succeeded: {response}")

            # delete the document
            operations.append("delete")
            response = self.delete_document_by_id(collection, id)
            if response["statusCode"] != 200:
                raise ValueError(f"delete failed: {response}")
            if "id" not in response or response["id"] != id:
                raise ValueError(f"delete failed: wrong id: {response}")
            response = self.query_document_by_id(collection, id)
            if response["statusCode"] != 404:
                raise ValueError(
                    f"query document after delete failed (succeeded): {response}"
                )
            log.append(f"delete_document succeeded: {response}")

            # clean up
            operations.append("clean up")
            self.__get_database().drop_collection(collection)

            return f"DB test passed: {operations}<br><br>{'<br>'.join(log)}"
        except Exception as e:
            self.__get_database().drop_collection(collection)
            return f"DB test failed: {operations}<br><br>--- {'<br>--- '.join(log)}<br><pre>{e}</pre><pre>{traceback.format_exc()}</pre>"

    # utility methods
    def __convert_to_oid(self, id: str | dict[str, Any] | ObjectId) -> ObjectId:
        if type(id) == dict:
            return ObjectId(id["$oid"])
        elif type(id) == str:
            return ObjectId(id)
        elif type(id) == ObjectId:
            return id
        else:
            return ObjectId(None)
