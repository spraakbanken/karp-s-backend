from contextlib import contextmanager
import json
import sys
import time
from typing import Any, Iterable, Iterator, Sequence, cast
import mysql.connector
from mysql.connector.abstracts import MySQLConnectionAbstract
from mysql.connector.cursor import MySQLCursor

from karps.config import Env, Field, MainConfig, ResourceConfig
from karps.errors.errors import GroupConcatError, UserError
from karps.logging import get_sql_logger
from karps.models import CountRequest, Request
from karps.query.query import Query, ReadyQuery, get_query
from karps.database.query import ELEMENT_SEPARATOR, FIELD_SEPARATOR, SQLQuery, select


def get_connection(config: Env) -> MySQLConnectionAbstract:
    connection = mysql.connector.connect(
        host=config.host,
        user=config.user,
        password=config.password,
        database=config.database,
    )
    # we don't use pooling and casting improves type checking
    return cast(MySQLConnectionAbstract, connection)


sql_logger = get_sql_logger()


@contextmanager
def get_cursor(config: Env) -> Iterator[MySQLCursor]:
    connection = get_connection(config)
    connection.get_warnings = True
    cursor = None
    try:
        # When connection.cursor is called without arguments, a MySQLCursor-instance is returned
        # Explicitly casting improves type hints from cursor-methods such as fetchall
        cursor = cast(MySQLCursor, connection.cursor())
        yield cursor
    finally:
        if cursor:
            cursor.close()
        connection.close()


def fetchall(cursor: MySQLCursor, sql: str, params: tuple[Any]) -> tuple[list[str], list[tuple]]:
    execute_took = "-1"
    fetchall_took = "-1"
    warnings = ()
    used_sql = None
    try:
        bf = time.time()
        cursor.execute(sql, params)
        used_sql = cursor.statement  # for logging purposes
        execute_took = time.time() - bf
        columns = [desc[0] for desc in cursor.description or ()]
        bf = time.time()
        rows = cursor.fetchall()
        fetchall_took = time.time() - bf
        warnings = cursor.warnings or ()

        # if group_concat_max_len was exceeded, raise error immediately
        for warning in warnings:
            if 1260 == warning[1]:
                raise GroupConcatError()
        return columns, rows
    finally:
        sql_logger.info(
            "",
            {"q": used_sql or sql, "execute_took": execute_took, "fetchall_took": fetchall_took, "warnings": warnings},
            exc_info=sys.exc_info()[0],  # pyright: ignore[reportArgumentType]
        )


def _check_sort_allowed(resource_config, sort):
    """
    Raise if any field name used in sort is not available in the given resource
    """
    for field, _ in sort:
        if field not in resource_config.field_names:
            raise UserError(f'Sort by "{field}" is not supported in "{resource_config.resource_id}"')


def _get_data_selection(
    main_config: MainConfig, resource_config: ResourceConfig, selection: Iterable[str]
) -> list[tuple[str | ReadyQuery, str | None]]:
    """
    Takes a resource configuration and the requested selection and returns the selection to be used
    along with any needed aliases. If selection is ["*"] all fields in resource will be selected
    """
    sel: list[tuple[str | ReadyQuery, str | None]] | None = None

    collection_fields: list[Field] = []
    field_lookup = main_config.fields

    sel = []
    if "*" in selection:
        for resource_field in resource_config.fields:
            field = field_lookup[resource_field.name]
            if field.collection:
                collection_fields.append(field)
            else:
                sel.append((resource_field.name, None))
    else:
        for col in selection:
            # don't send in resource_id here since it is not actually a column
            if col not in ["resource_id", "entry_word"]:
                field = field_lookup[col]
                if field.collection:
                    collection_fields.append(field)
                else:
                    sel.append((col, None))

    if "resource_id" in selection:
        sel.append((f"'{resource_config.resource_id}'", "resource_id"))
    if "entry_word" in selection:
        sel.append((resource_config.entry_word.field, "entry_word"))

    for field in collection_fields:
        quoted_name = f"`{field.name}`"
        if field.fields:
            object_field_names = [field_name for field_name in field.fields]
            concat_ws: str = f"CONCAT_WS('{FIELD_SEPARATOR}', {','.join([f'`{inner_field_name}`' for inner_field_name in object_field_names])})"
        else:
            concat_ws = quoted_name

        inner_query = (
            select(
                [
                    (
                        f"GROUP_CONCAT({concat_ws} ORDER BY __parent_id SEPARATOR '{ELEMENT_SEPARATOR}')",
                        quoted_name,
                    ),
                ]
            )
            .from_table(f"{resource_config.resource_id}__{field.name}")
            .where(("__parent_id = __id", ()))
            .group_by(["__parent_id"])
            .to_string()[0]
        )
        sel.append((inner_query, quoted_name))
    return sel


def _get_search(
    main_config: MainConfig,
    resource_config: ResourceConfig,
    q: Query,
    selection: Iterable[str] = ("*"),
    sort: Sequence[tuple[str, str]] = (),
) -> SQLQuery | None:
    fields = main_config.fields

    sel = _get_data_selection(main_config, resource_config, selection)

    sql_q = select(sel).from_table(resource_config.resource_id)

    # get sql where clause from query
    query_fields, main_query, collection_queries = get_query(main_config, resource_config.entry_word.field, q)

    ignore_resource = False
    for field in query_fields:
        if field not in resource_config.field_names:
            # if a query is posed with a field that is not supported in the resource, ignore the resource
            ignore_resource = True
            break
    if ignore_resource:
        return None

    for where_field, count, where in collection_queries:
        # add where clause to inner/cte/join-query
        sql_q.join(where_field, count=count, where=where)

    # join tables that are used in selection
    for field in [s[0] for s in sel]:
        if field not in fields:
            continue

        if fields[field].collection:
            where_kwarg: dict[str, Any] = {}
            if fields[field].type == "table":
                where_kwarg["field_names"] = list(fields[field].fields.keys())
            aliases = [alias for col, alias in sel if col == field]
            if aliases:
                where_kwarg["alias"] = aliases[0]
    if main_query:
        sql_q.where(main_query)

    if sort:
        tiebreaker = ("__id", "desc")
        if sort[0][0] == "_default":
            order = sort[0][1]
            # use the resource's default field with tiebreaker field for stable sort
            sql_q.order_by([(resource_config.entry_word.field, order), tiebreaker])
        else:
            # update any use of entryWord to the actual field
            resource_sort = [
                (resource_config.entry_word.field if field in ["entryWord", "entry_word"] else field, order)
                for (field, order) in sort
            ]
            # check that the sort fields are available in resource
            _check_sort_allowed(resource_config, resource_sort)
            # add tiebreaker field for stable sort
            resource_sort.append(tiebreaker)
            sql_q.order_by(resource_sort)
    return sql_q


def get_search(
    main_config: MainConfig,
    resources: list[ResourceConfig],
    q: Query,
    selection: Iterable[str] = ("*"),
    sort: Sequence[tuple[str, str]] = (),
) -> tuple[list[ResourceConfig], list[SQLQuery]]:
    """
    For each resource, creates a select statement with a where clause with constraints from q
    Returns a tuple of resource IDs and corresponding queries, because it is possble that
    not all requested resources are supported for the search.
    """
    res_resources = []
    res_q = []
    for resource_config in resources:
        sql_q = _get_search(main_config, resource_config, q, selection, sort)
        if sql_q:
            res_resources.append(resource_config)
            res_q.append(sql_q)
    return res_resources, res_q


def add_aggregation(
    queries: Sequence[tuple[ResourceConfig | None, SQLQuery]],
    compile: Sequence[str],
    column: tuple[str, str],
    sort: Sequence[tuple[str, str]] = (),
):
    def inner(
        queries: Sequence[tuple[ResourceConfig | None, SQLQuery]],
        compile: Sequence[str],
        collect: Sequence[str] = [],
        innermost=False,
    ) -> SQLQuery:
        """
        Takes a string containing an list of SQL queries and does aggregations on
        the fields given in columns

        TODO if compile field is collection, the json_field must be expanded to as many rows as there are in the fields, use JSON_TABLE
        each result column and the field to be presented in it must be included in the inner rows
        """
        if compile[-1] == "_count" if len(compile) > 0 else False:
            sel: list[tuple[str, str | None]] = []
        elif innermost:
            sel = [("COUNT(*)", "count")]
        else:
            sel = [("IFNULL(SUM(count), 0)", "count")]
        for c in compile:
            if c != "_count":
                if (c, None) not in sel:
                    sel.append((c, None))
        # TODO handle different sizes of collect
        for field in collect[0:1]:
            inner_fields = []
            if len(collect) > 1:
                if len(collect) > 2:
                    raise Exception()
                for tmpfield in collect[1:]:
                    if tmpfield != "_count":
                        inner_fields.append(f"'{tmpfield}', `entry_data`")
            if field != "_count":
                sel.append(
                    (
                        # TODO move all sql generation into karps.database.query
                        f"CONCAT('[', GROUP_CONCAT(JSON_OBJECT('{field}', `{field}`,'count', `count`{',' + ','.join(inner_fields) if inner_fields else ''})), ']')",
                        "`entry_data`",
                    )
                )

        s = select(sel).from_inner_query(queries)
        if compile and compile[-1] != "_count":
            s.group_by(compile)
        return s

    agg_s = None
    # columns[0][1] could be "_count", which just does _count on columns[0][0]
    # first aggregation
    agg_s = inner(queries, compile=list(compile) + list(column), innermost=True)
    # second level, this will be used for data columns
    if column:
        agg_s = inner(
            [(None, agg_s)],
            compile=(list(compile) + [column[0]]),
            collect=[column[1]],
            innermost=column[1] == "_count",
        )
    # final level, adds sorting
    s = inner([(None, agg_s)], compile=compile, collect=column)

    if not sort or sort[0][0] == "_default":
        order = sort[0][1] if sort else "asc"
        sorts = [(field, order) for field in compile]
        s.order_by(sorts)
    else:
        for field, _ in sort:
            if field not in compile:
                raise UserError(f'Sort by "{field}" is not supported in with compile: {", ".join(compile)}')
        s.order_by(sort)
    return s


def run_searches(
    config: Env,
    sql_queries: Iterable[SQLQuery],
    request: CountRequest,
    bool_fields: Iterable = (),
    collection_fields: Iterable = (),
    table_fields: dict[str, list[str]] = {},  # TODO default val
) -> Iterator[tuple[list[str], list[list[Any]]]]:
    results = run_paged_searches(
        config,
        sql_queries,
        bool_fields=bool_fields,
        collection_fields=collection_fields,
        table_fields=table_fields,
        request=request,
    )
    for columns, result in results:
        yield columns, result


def run_count(
    config: Env,
    in_sql_queries: Iterable[SQLQuery],
) -> Iterable[int]:
    """
    fetch the total counts for each resource/query
    """
    with get_cursor(config) as cursor:
        for s in in_sql_queries:
            # TODO weird API - must set paged=True for count_queries to be created
            _, count_query = s.to_string(paged=True)
            if not count_query:
                raise RuntimeError("should not happen")
            (count_query, params) = count_query
            _, count_result = fetchall(cursor, count_query, params)
            yield count_result[0][0]


def run_paged_searches(
    config: Env,
    in_sql_queries: Iterable[SQLQuery],
    size: int | None = None,
    _from: int = 0,
    bool_fields: Iterable = (),  # TODO create a class for the parameters only used to parse the result data
    collection_fields: Iterable = (),
    table_fields: dict[str, list[str]] = {},  # TODO default val
    request: Request = Request(),
    pagination_state: list[int] | None = None,
) -> Iterable[tuple[list[str], list[list[Any]]] | None]:
    """
    in_sql_queries contains one query per resource to search

    Returns a tuple with [Result,PaginationState]
    Result is a list where is element is either:
    - the result for a resource
    - None if the resource is not in the hit window (only if size and _from is used)
    """
    paged = size is not None

    count_res: Iterable[int] = []
    if pagination_state is None:
        if paged and _from != 0:
            # if pagination_state was not given by user, generate it.
            #  since this is very slow compared to just fetching a page, it should only be the fallback.
            count_res = run_count(config, in_sql_queries)
    else:
        count_res = pagination_state

    def gen() -> Iterable[SQLQuery | None]:
        """
        if the query uses paging, be must add the limits from user supplied _from and size
        but also count_res, which contain the number of hits in each resource

        this is a generator to avoid fetching totals (count_res) for resources not used in query
        """
        if paged and _from != 0:
            total_count = 0
            # use count_res to know which queries to execute
            for count, q in zip(count_res, in_sql_queries, strict=True):
                if total_count <= _from < total_count + count:
                    # offset within resource
                    from_in_resource = _from - total_count
                    yield q.from_page(from_in_resource)
                elif count != 0 and _from < total_count + count:
                    # possible future pages
                    yield q
                else:
                    # the page we want to see is after this resource or there are no hits for resource
                    yield None
                total_count += count
        else:
            yield from in_sql_queries

    res = []
    size_fetched = 0
    for q in gen():
        if q is None or size and size_fetched >= size:
            # before or after hit window - add placeholder for resource
            res.append(None)
        else:
            if paged:
                if size:
                    resource_query = q.add_size(size - size_fetched).to_string(paged=True)
                else:
                    raise RuntimeError("paged is literally defined as 'size is not None'")
            else:
                resource_query = q.to_string(paged=False)
            (sql_query, params) = resource_query[0]
            with get_cursor(config) as cursor:
                result_columns, result = fetchall(cursor, sql_query, params)

            if paged:
                size_fetched += len(result)

            new_result = []
            for row in result:
                new_row = _handle_entry_row(
                    result_columns,
                    row,
                    bool_fields=bool_fields,
                    collection_fields=collection_fields,
                    table_fields=table_fields,
                    request=request,
                )
                new_result.append(new_row)
            res.append((result_columns, new_result))

    return res


def _handle_entry_row(
    result_columns: list[str],
    row,
    bool_fields: Iterable = (),
    collection_fields: Iterable = (),
    table_fields: dict[str, list[str]] = {},
    request: Request = Request(),
) -> list[Any]:
    """
    Parse the values for a row in the result set.

    if request isinstance of CountRequest special handling is done to
    parse the data for the columns not in compile
    """
    new_row = []
    for i, column in enumerate(result_columns):
        if isinstance(request, CountRequest) and i > len(request.compile):
            # for statistics, data shown but not used in compile are returned in a column
            # in JSON format. in the JSON, there are counts for each level and possibly values
            if row[i] is None:
                # this can happen if there are zero hits
                entries_data = []
            else:
                entries_data = json.loads(str(row[i]))
            for elem in entries_data:
                for key in elem:
                    if key not in [request.columns[0], "count"]:
                        elem[key] = json.loads(str(elem[key]))
                        #  elem[key] is a list. Each element in elem[key] is
                        # an object with keys <field> and count, if <field> is a collection,
                        # the value must be separated
                        field = request.columns[1]
                        if field in collection_fields:
                            for x in elem[key]:
                                if x[field]:
                                    vals = x[field].split(ELEMENT_SEPARATOR)
                                    if field in table_fields:
                                        x[field] = _create_table_rows(table_fields[field], vals)
                                    else:
                                        x[field] = vals
                                else:
                                    x[field] = []
            new_row.append(entries_data)
        elif column == "count":
            new_row.append(int(row[i]))
        elif column in collection_fields:
            vals = row[i].split(ELEMENT_SEPARATOR) if row[i] else []
            if column in table_fields:
                # TODO does not parse booleans
                new_row.append(_create_table_rows(table_fields[column], vals))
            else:
                if column in bool_fields:
                    vals = [val == 1 for val in vals]
                new_row.append(vals)
        else:
            res = row[i]
            if column in bool_fields:
                # parse boolean
                res = res == 1
            new_row.append(res)
    return new_row


def _create_table_rows(keys: Iterable[str], vals: list[str]) -> list[dict[str, Any]]:
    """
    This takes a list of values to turn into objects for tables rows when field.type == "table"
    """
    return [dict(zip(keys, val.split(FIELD_SEPARATOR))) for val in vals]
