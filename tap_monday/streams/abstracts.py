from abc import ABC, abstractmethod
import json
from typing import Any, Dict, Tuple, Iterator, List
from singer import (
    Transformer,
    get_bookmark,
    get_logger,
    metrics,
    write_bookmark,
    write_record,
    write_schema,
    metadata
)
from tap_monday.exceptions import MondayForbiddenError, MondayGraphQLInternalError

LOGGER = get_logger()


class BaseStream(ABC):
    """
    A Base Class providing structure and boilerplate for generic streams
    and required attributes for any kind of stream
    ~~~
    Provides:
     - Basic Attributes (stream_name,replication_method,key_properties)
     - Helper methods for catalog generation
     - `sync` and `get_records` method for performing sync
    """
    _graphql_query = ""
    url_endpoint = ""
    path = ""
    page_size = 100
    next_page_key = "page"
    headers = {'Accept': 'application/json'}
    object_to_id = {}
    children = []
    parent = ""
    data_key = ""
    parent_bookmark_key = ""
    graphql_query_key = "query"
    root_field = None
    check_access_fields = "__typename"
    extra_fields = {}
    excluded_fields = []
    pagination_supported = False
    cursor = None

    def __init__(self, client=None, catalog=None) -> None:
        self.client = client
        self.catalog = catalog
        self.schema = catalog.schema.to_dict() if catalog else {}
        self.metadata = metadata.to_map(catalog.metadata) if catalog else {}
        self.child_to_sync = []
        self.params = {}
        self.data_payload = {}
        self.http_method = "POST"
        self.page_size = self.client.config.get("page_size", self.page_size) if client else self.page_size

    @property
    @abstractmethod
    def tap_stream_id(self) -> str:
        """Unique identifier for the stream.

        This is allowed to be different from the name of the stream, in
        order to allow for sources that have duplicate stream names.
        """

    @property
    @abstractmethod
    def replication_method(self) -> str:
        """Defines the sync mode of a stream."""

    @property
    @abstractmethod
    def replication_keys(self) -> List:
        """Defines the replication key for incremental sync mode of a
        stream."""

    @property
    @abstractmethod
    def key_properties(self) -> Tuple[str, str]:
        """List of key properties for stream."""

    def check_access(self) -> bool:
        """
        Verify that the API credentials have read access to this stream.
        Returns True if accessible, False if not.
        Child streams always return True (access is governed by the parent check).
        """
        if self.parent:
            return True

        root_bare = (self.root_field or "").split("(")[0].strip()
        if not root_bare:
            return True

        url = self.get_url_endpoint()
        self.update_params()
        body = json.dumps({"query": f"query {{ {root_bare} {{ {self.check_access_fields} }} }}"})
        try:
            self.client.make_request(self.http_method, url, self.params, self.headers, body=body)
            return True
        except MondayForbiddenError:
            LOGGER.warning(
                "Stream '%s' does not have read permission (403), excluding from catalog.",
                self.__class__.__name__,
            )
            return False
        except MondayGraphQLInternalError:
            LOGGER.warning(
                "Stream '%s' kept returning a server error during access check after retries — "
                "this likely indicates a missing app installation or insufficient permissions. "
                "Excluding from catalog.",
                self.__class__.__name__,
            )
            return False

    def is_selected(self):
        return metadata.get(self.metadata, (), "selected")

    def prune_inaccessible_fields(self, schema: dict, field_metadata: list) -> None:
        """Probe individual fields that may not be accessible on all plans and
        remove them from *schema* (mutates in place) if the API returns an error.
        Also removes the corresponding metadata entries from *field_metadata*.
        Override in subclasses that have plan-gated fields.
        Default implementation is a no-op.
        """
        pass

    @abstractmethod
    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """
        Performs a replication sync for the stream.
        ~~~
        Args:
         - state (dict): represents the state file for the tap.
         - transformer (object): A Object of the singer.transformer class.
         - parent_obj (dict): The parent object for the stream.

        Returns:
         - bool: The return value. True for success, False otherwise.

        Docs:
         - https://github.com/singer-io/getting-started/blob/master/docs/SYNC_MODE.md
        """

    def get_records(self, parent_record: Dict = None) -> Iterator:
        """Interacts with api client interaction and pagination."""
        next_page = 1
        while next_page:
            response = self.client.make_request(
                self.http_method, self.url_endpoint, self.params, self.headers, body=json.dumps(self.data_payload), path=self.path
            )
            raw_records = self.get_dot_path_value(response, self.data_key)
            raw_records = self.parse_raw_records(raw_records)
            yield from raw_records

            next_page = self.update_pagination_key(raw_records, parent_record, next_page)

    def write_schema(self) -> None:
        """
        Write a schema message.
        """
        try:
            write_schema(self.tap_stream_id, self.schema, self.key_properties)
        except OSError as err:
            LOGGER.error(
                "OS Error while writing schema for: {}".format(self.tap_stream_id)
            )
            raise err

    def update_params(self, **kwargs) -> None:
        """
        Update params for the stream
        """
        self.params.update(kwargs)

    def add_object_to_id(self, record: Dict) -> Dict:
        """
        Adds identifier fields to a record based on nested object mappings.
        """
        for key in self.object_to_id:
            mapped_id_field = self.object_to_id[key] + "_id"
            value = record.get(key)
            if value:
                record[mapped_id_field] = value["id"]
            else:
                record[mapped_id_field] = None
        return record

    def modify_object(self, record: Dict, parent_record: Dict = None) -> Dict:
        """Modify the record before writing to the stream."""
        record = self.add_object_to_id(record)
        return record

    def get_url_endpoint(self, parent_obj: Dict = None) -> str:
        """
        Get the URL endpoint for the stream
        """
        return self.url_endpoint or f"{self.client.base_url}/{self.path}"

    def update_data_payload(self, graphql_query: str = None, parent_obj: Dict = None, **kwargs) -> None:
        """
        Update JSON body for GraphQL API. Injects query string if provided.
        """
        if graphql_query:
            self.data_payload[self.graphql_query_key] = graphql_query
        self.data_payload.update(kwargs)

    def get_dot_path_value(self, record: dict, dotted_path: str, default=None):
        """
        Safely retrieve a nested value from a dictionary using a dotted key path.
        This method navigates through a dictionary using a dot-separated string
        (e.g., "user.address.city") to access deeply nested values.
        """
        keys = dotted_path.split(".")
        value = record
        for key in keys:
            if isinstance(value, dict) and key in value:
                value = value[key]
            else:
                return default

        if isinstance(value, dict):
            return [value]
        elif isinstance(value, list):
            return value

    def parse_raw_records(self, raw_data: Any) -> List[Dict]:
        """Default implementation — override if structure varies."""
        return raw_data or []

    def update_pagination_key(self, raw_records, parent_record, next_page):
        """Updates the pagination key for fetching the next page of results."""
        if not self.pagination_supported:
            return None
        if not raw_records or len(raw_records) < self.page_size:
            return None
        next_page += 1
        self.update_data_payload(self._graphql_query, parent_record, page=next_page)
        return next_page

    def _is_object(self, schema: dict) -> bool:
        """
        Determine if the given schema represents a JSON object.
        """
        type_ = schema.get("type", [])
        return "object" in ([type_] if isinstance(type_, str) else type_)

    def _is_array_of_objects(self, schema: dict) -> bool:
        """
        Determine if the given schema represents an array of objects.
        """
        type_ = schema.get("type", [])
        if "array" in ([type_] if isinstance(type_, str) else type_):
            items = schema.get("items", {})
            return self._is_object(items)
        return False

    def _collect_extra_tree(self, extra_fields: dict) -> dict:
        """
        Convert a flat dictionary of dotted-path extra fields into a nested tree structure.
        """
        tree = {}
        for path, fields in extra_fields.items():
            parts = path.split(".")
            node = tree
            for part in parts:
                node = node.setdefault(part, {})
            node["_extras"] = fields
        return tree

    def _process_properties(
    self,
    properties: dict,
    depth: int,
    parent_path: str = "",
    extras_branch: dict = None,
    indent: int = 1
    ) -> str:
        """
        Recursively constructs a GraphQL query string based on the JSON schema properties and any extra fields.
        This function handles nested objects, arrays of objects, and merges extra fields.
        """
        lines = []
        prefix = " " * (indent * depth)

        schema_keys = set(properties.keys() if properties else [])
        extra_keys = set(extras_branch.keys()) if extras_branch else set()
        all_keys = sorted((schema_keys | extra_keys) - {"_extras"})

        all_keys = [
            key for key in all_keys
            if ((f"{parent_path}.{key}") if parent_path else key) not in self.excluded_fields
        ]

        for key in all_keys:
            full_path = f"{parent_path}.{key}" if parent_path else key
            prop = properties.get(key, {}) if properties else {}
            child_extras = extras_branch.get(key, {}) if extras_branch else {}

            if self._is_object(prop):
                nested = self._process_properties(
                    prop.get("properties", {}),
                    depth,
                    full_path,
                    extras_branch=child_extras,
                    indent=indent
                )
                lines.append(f"{prefix}{key} {{{nested}{prefix}}}")

            elif self._is_array_of_objects(prop):
                nested = self._process_properties(
                    prop.get("items", {}).get("properties", {}),
                    depth,
                    full_path,
                    extras_branch=child_extras,
                    indent=indent
                )
                lines.append(f"{prefix}{key} {{{nested}{prefix}}}")

            elif child_extras:
                nested_schema = {}
                nested = self._process_properties(
                    nested_schema,
                    depth,
                    full_path,
                    extras_branch=child_extras,
                    indent=indent
                )
                if child_extras and "_extras" in child_extras:
                    for extra in child_extras["_extras"]:
                        nested += " " * (indent * (depth)) + extra
                if nested.strip():
                    lines.append(f"{prefix}{key} {{{nested}{prefix}}}")
                else:
                    lines.append(f"{prefix}{key}")
            else:
                lines.append(f"{prefix}{key}")

        return "".join(lines)

    def get_graphql_query(self, root_field: str, indent: int = 1, level: int = 1) -> str:
        """
        Generate a GraphQL query string from JSON schema, including extra fields.
        Supports injecting extra fields even when paths are not in the schema.

        If the root_field has nested query items, the closing brackets (}) needs to be added later
        during query construction.

        Args:
            root_field (str): Root field String.
            indent (int): Indentation spaces.
            level (int): Starting indentation level.

        Returns:
            str: GraphQL query string
        """
        extra_fields = self.extra_fields or {}
        schema_properties = self.schema.get("properties", {})

        extra_tree = self._collect_extra_tree(extra_fields)
        inner_body = self._process_properties(
            schema_properties,
            depth=level,
            parent_path="",
            extras_branch=extra_tree,
            indent=indent
        )

        if root_field:
            outer_indent = " " * indent * level
            inner_body = f"{outer_indent}{root_field} {{{inner_body}{outer_indent}}}"
        return f"query {{{inner_body}}}"


class IncrementalStream(BaseStream):
    """Base Class for Incremental Stream."""
    def get_bookmark(self, state: dict, stream: str, key: Any = None) -> int:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        return get_bookmark(
            state,
            stream,
            key or self.replication_keys[0],
            self.client.config["start_date"],
        )

    def write_bookmark(self, state: dict, stream: str, key: Any = None, value: Any = None) -> Dict:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        if not (key or self.replication_keys):
            return state

        current_bookmark = get_bookmark(state, stream, key or self.replication_keys[0], self.client.config["start_date"])
        value = max(current_bookmark, value)
        return write_bookmark(
            state, stream, key or self.replication_keys[0], value
        )

    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """Implementation for `type: Incremental` stream."""
        bookmark_date = self.get_bookmark(state, self.tap_stream_id)
        current_max_bookmark_date = bookmark_date
        self.url_endpoint = self.get_url_endpoint(parent_obj)
        self._graphql_query = self.get_graphql_query(self.root_field)
        self.update_data_payload(graphql_query=self._graphql_query, parent_obj=parent_obj)

        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in self.get_records(parent_obj):
                record = self.modify_object(record, parent_obj)
                transformed_record = transformer.transform(
                    record, self.schema, self.metadata
                )
                record_timestamp = transformed_record[self.replication_keys[0]]
                if record_timestamp >= bookmark_date:
                    if self.is_selected():
                        write_record(self.tap_stream_id, transformed_record)
                        counter.increment()

                    current_max_bookmark_date = max(
                        current_max_bookmark_date, record_timestamp
                    )
                    for child in self.child_to_sync:
                        child.sync(state=state, transformer=transformer, parent_obj=record)

            state = self.write_bookmark(state, self.tap_stream_id, value=current_max_bookmark_date)
            return counter.value, state


class FullTableStream(BaseStream):
    """Base Class for Incremental Stream."""
    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """Abstract implementation for `type: Fulltable` stream."""
        self._graphql_query = self.get_graphql_query(self.root_field)
        self.url_endpoint = self.get_url_endpoint(parent_obj)
        self.update_data_payload(graphql_query=self._graphql_query, parent_obj=parent_obj)
        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in self.get_records(parent_obj):
                record = self.modify_object(record, parent_obj)
                transformed_record = transformer.transform(
                    record, self.schema, self.metadata
                )
                if self.is_selected():
                    write_record(self.tap_stream_id, transformed_record)
                    counter.increment()

                for child in self.child_to_sync:
                    child.sync(state=state, transformer=transformer, parent_obj=record)

            return counter.value, state


class ParentChildBookmarkMixin:
    """
    Mixin to extend bookmark handling for streams with child streams.
    """
    def get_bookmark(self, state: Dict, stream: str, key: Any = None) -> int:
        """
        Get the minimum bookmark value among the parent and its incremental children,
        excluding full-table replication children.
        """
        min_parent_bookmark = super().get_bookmark(state, stream) if self.is_selected() else ""

        for child in self.child_to_sync:
            if not child.is_selected():
                continue
            if getattr(child, "replication_method", "").upper() == "FULL_TABLE":
                continue

            child_replication_key = child.replication_keys[0]
            child_bookmark = super().get_bookmark(state, child.tap_stream_id, key=child_replication_key)

            if min_parent_bookmark:
                min_parent_bookmark = min(min_parent_bookmark, child_bookmark)
            else:
                min_parent_bookmark = child_bookmark

        return min_parent_bookmark

    def write_bookmark(self, state: Dict, stream: str, key: Any = None, value: Any = None) -> Dict:
        """
        Write the bookmark value to the parent and all incremental children.
        """
        if self.is_selected():
            super().write_bookmark(state, stream, value=value)

        for child in self.child_to_sync:
            if not child.is_selected():
                continue
            if getattr(child, "replication_method", "").upper() == "FULL_TABLE":
                continue

            bookmark_key = f"{self.tap_stream_id}_{self.replication_keys[0]}"
            super().write_bookmark(state, child.tap_stream_id, key=bookmark_key, value=value)

        return state

