"""Which part of a JSON column an expression reads, whatever the dialect spells it.

:mod:`.column_lineage` says which columns an expression reads. For a column that holds
a JSON document that is one answer for everything, so each read also carries the path
in the document it reached and what became of the value found there.

A :class:`Step` is one such move. An extraction moves down its path; a cast, a parse or
a ``coalesce`` hands the document on; a function that takes the text apart uses it.
:func:`steps` says which move each child of an expression goes through, and
:func:`then` puts two together, so a document parsed in one CTE and read by path in
the next is one path from the column.

Paths are written as ``explore shape`` writes them (:func:`.json_shape.render_path`):
``$.items[].sku``, whether the SQL asks for every element or the first.

**No path is guessed.** One built at run time, one no path here can express, a function
Dex does not know, or a path read after the text was rewritten each has a reason code.

Imports sqlglot, so it is imported only past the dialect gate.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from typing import Any, NamedTuple, TypeVar

from sqlglot import expressions as exp
from sqlglot import jsonpath
from sqlglot.dialects.dialect import Dialect

from ..adapters.json_shape import ELEMENTS, IDENTIFIER_KEY, KEY, MAP_VALUES

Path = tuple[str, ...]

# What became of the value at the path.
#: It is handed on as it is.
HELD = ""
#: It went into something else: a comparison, a hash, a sum.
USED = "used"
#: Only whether it is there was looked at: a null test, a length, a type.
PRESENCE = "presence"
#: It was built into a new document or struct.
BUILT = "built"

NOT_LITERAL = "json_path_not_literal"
UNSUPPORTED = "json_path_unsupported"
UNKNOWN_FUNCTION = "json_function_unsupported"
REWRITTEN = "json_text_rewritten"
#: Why the path of a read is not known.
REASONS = frozenset({NOT_LITERAL, UNSUPPORTED, UNKNOWN_FUNCTION, REWRITTEN})

#: A model that reads its own relation can nest a path without end.
MAX_SEGMENTS = 32


class Step(NamedTuple):
    """One move: down ``path``, and what became of the value there."""

    path: Path = ()
    state: str = HELD
    #: Whether the move shows the value to be JSON. A dot or a bracket alone does
    #: not: it reads a struct or an array the same way.
    json: bool = False
    #: Whether the value is a list of what the path matches, as a wildcard gives.
    listed: bool = False
    #: Whether a type took fields out of the value: a cast to a struct, a schema.
    typed: bool = False


PASS = Step()
#: Handed on by something that takes or gives JSON alone.
PARSED = Step(json=True)
USE = Step(state=USED)
LOOK = Step(state=PRESENCE)
BUILD = Step(state=BUILT)
ELEMENT = Step((ELEMENTS,))
#: Whether there are elements or keys at all.
COUNTED = Step((ELEMENTS,), PRESENCE, True)
#: The same, of a list that may be no JSON.
PLACES = COUNTED._replace(json=False)

Move = TypeVar("Move", bound=Any)


def then(first: Move, second: Any) -> Move:
    """``first`` (a :class:`Step` or a read) and then ``second``."""

    if first.state == HELD:
        path, listed = second.path, second.listed
        state = second.state
        if first.listed and path:
            if path[0] != ELEMENTS:
                state = UNSUPPORTED  # a field of a list of matches
            path = path[1:]
        elif first.listed:
            listed = True
        path = first.path + path
        if len(path) > MAX_SEGMENTS:
            path, state = path[:MAX_SEGMENTS], UNSUPPORTED
        return first._replace(
            path=path,
            state=state,
            json=first.json or second.json,
            listed=listed,
            typed=first.typed or second.typed,
        )
    if first.state == USED and not first.path and second.json:
        # A path read from text that is no longer the column's own.
        return first._replace(state=REWRITTEN, json=True)
    return first


# --- paths ------------------------------------------------------------------

_IDENTIFIER = re.compile(IDENTIFIER_KEY)


def key_segment(key: str) -> str:
    """The segment for one key. A key that reads as an identifier (an email, a date, a
    number) is a value and not a field name, so it is withheld as ``explore shape``
    withholds it, and the read is one of the map's values."""

    return MAP_VALUES if _IDENTIFIER.fullmatch(key) else KEY + key


def _segments(node: exp.Expression) -> Step:
    """The step a parsed JSONPath takes."""

    path: list[str] = []
    listed = False
    for part in node.expressions:
        held = part.this if "this" in part.args else None
        if isinstance(part, exp.JSONPathRoot):
            continue
        if isinstance(part, exp.JSONPathWildcard):
            path.append(MAP_VALUES)
            listed = True
        elif isinstance(part, exp.JSONPathKey):
            if isinstance(held, exp.JSONPathWildcard):
                path.append(MAP_VALUES)
                listed = True
            elif isinstance(held, str):
                path.append(key_segment(held))
            else:
                return Step(tuple(path), UNSUPPORTED, True)
        elif isinstance(part, exp.JSONPathSubscript):
            if isinstance(held, (exp.JSONPathWildcard, exp.JSONPathSlice)):
                path.append(ELEMENTS)
                listed = True
            elif isinstance(held, str) and not held.lstrip("-").isdigit():
                path.append(key_segment(held))
            elif isinstance(held, (int, str)):
                path.append(ELEMENTS)
            else:
                return Step(tuple(path), UNSUPPORTED, True)
        else:  # a filter, a script, a union, or `..` at any depth
            return Step(tuple(path), UNSUPPORTED, True)
    return Step(tuple(path), HELD, True, listed)


_MODE = re.compile(r"^\s*(lax|strict)\s+", re.IGNORECASE)
#: A place counted from the end, or a quoted key, which can hold the same text.
_FROM_THE_END = re.compile(r""""(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|(?P<at>\[#-\d+\])""")


def _jsonpath(text: str, dialect: str) -> Step:
    """The step ``$.a.b``, or a bare ``a.b``, takes."""

    text = _FROM_THE_END.sub(
        lambda found: "[0]" if found["at"] else found[0], _MODE.sub("", text)
    ).strip()
    if text in ("", "$"):
        return Step(json=True)
    if dialect == "snowflake":
        pass  # its paths have no root, and `$` is part of a name
    elif not text.startswith(("$", "[")):
        text = f"$.{text}"
    elif text.startswith("["):
        text = f"${text}"
    try:
        return _segments(jsonpath.parse(text, dialect=dialect))
    except Exception:  # its message quotes the path
        return Step((), UNSUPPORTED, True)


def _key(node: Any) -> str | None:
    """The segment one argument names: a key, or a place in an array."""

    if isinstance(node, exp.Neg):
        node = node.this
    if not isinstance(node, exp.Literal):
        return None
    return key_segment(node.name) if node.is_string else ELEMENTS


def _keys(nodes: Iterable[Any]) -> Step:
    """The step a list of keys takes, one argument each."""

    path: list[str] = []
    for node in nodes:
        segment = _key(node)
        if segment is None:
            return Step(tuple(path), NOT_LITERAL, True)
        path.append(segment)
    return Step(tuple(path), HELD, True)


def _braces(text: str) -> Step:
    """Postgres' ``'{a,b,0}'``."""

    inner = text.strip()
    if not (inner.startswith("{") and inner.endswith("}")) or "\\" in inner:
        return Step((), UNSUPPORTED, True)
    path = []
    for quoted, plain in re.findall(r'"([^"]*)"|([^,{}"]+)', inner[1:-1]):
        name = quoted or plain.strip()
        whole = not quoted and name.lstrip("-").isdigit()
        path.append(ELEMENTS if whole else key_segment(name))
    return Step(tuple(path), HELD, True)


def _path(node: Any, dialect: str) -> list[Step]:
    """The step, or one for each path, that a path argument takes."""

    if node is None:
        return [Step(json=True)]
    if isinstance(node, exp.Neg):
        node = node.this
    if isinstance(node, exp.JSONPath):
        return [_segments(node)]
    if isinstance(node, exp.Literal):
        if not node.is_string:
            return [Step((ELEMENTS,), HELD, True)]
        text = node.name
        if dialect == "duckdb":
            if text.startswith("/"):
                named = [
                    p.replace("~1", "/").replace("~0", "~") for p in text.split("/")
                ]
                path = [ELEMENTS if p.isdigit() else key_segment(p) for p in named[1:]]
                return [Step(tuple(path), HELD, True)]
            if not text.startswith("$"):
                return [Step((key_segment(text),), HELD, True)]
        return [_jsonpath(text, dialect)]
    if isinstance(node, exp.Array):
        every = [s for item in node.expressions for s in _path(item, dialect)]
        return [step._replace(listed=True) for step in every]
    return [Step((), NOT_LITERAL, True)]


# --- what each function does ------------------------------------------------


def _names(text: str) -> frozenset[str]:
    return frozenset(text.split())


#: Functions that hand on the document in their first argument, by sqlglot's name for
#: the expression or the SQL's own. ``to_json`` and its kin write a document back out.
_HANDS_ON = _names(
    "paren cast trycast safefunc alias collate filter ignorenulls "
    "respectnulls order limit having havingmax try max min "
    "anyvalue first last firstvalue lastvalue nthvalue lag lead argmax argmin window "
    "assumenotnull "
    "tonullable tostring to_varchar to_char try_cast any_value"
)
#: The same, by functions that show the value to be JSON.
_PARSES = _names(
    "parsejson jsonformat tovariant json jsonb try_parse_json "
    "parse_json "
    "json_parse to_super json_strip_nulls jsonb_strip_nulls jsonb_pretty json_pretty "
    "jsoncast"
)
_JSON_TYPES = _names("json jsonb variant super object")
_FIELDS = _names("struct map row object nested")
#: Functions whose value is a list of their first argument's.
_GATHERS = _names("arrayagg arrayuniqueagg groupuniqarray grouparray collect_list")
#: Functions of a whole document's validity.
_VALIDITY = _names(
    "json_valid is_valid_json is_valid_json_array isvalidjson pg_input_is_valid "
    "check_json try_validate_json"
)
#: Functions that look at how many elements or keys there are.
_COUNTS = _names(
    "arraysize array_size json_array_length jsonb_array_length get_array_length "
    "jsonlength json_length json_size jsonkeys jsonkeysatdepth json_keys "
    "jsonextractkeys json_object_keys jsonb_object_keys object_keys"
)
#: Functions that look at the type, or whether a value is there.
_LOOKS = _names(
    "jsontype json_type json_typeof jsonb_typeof typeof is_null_value isnullvalue "
    "is_object is_array is_varchar is_integer is_decimal is_boolean is_timestamp "
    "json_exists jsonexists jsonhas jsonb_path_exists jsonbexists jsonb_exists"
)
#: Extractions whose arguments after the first are keys, one each.
_BY_KEYS = _names(
    "json_extract_path json_extract_path_text jsonb_extract_path "
    "jsonb_extract_path_text jsonextractarrayraw jsonextractkeysandvalues "
    "jsonextractkeysandvaluesraw jsonextractraw jsonextractstring jsonextractint "
    "jsonextractuint jsonextractfloat jsonextractbool jsonhas jsonlength "
    "jsonextractkeys json_extract_array_element_text"
)
#: Extractions whose second argument is a path.
_BY_PATH = _names(
    "json_value json_query json_extract json_extract_string json_extract_scalar "
    "variant_get try_variant_get get_json_object json_exists jsonb_path_exists "
    "json_type json_array_length json_keys json_size jsontype jsonexists "
    "jsonkeys jsonkeysatdepth get_path json_length"
)
_EXTRACTIONS = _names(
    "jsonextract jsonextractscalar jsonbextract jsonbextractscalar jsonextractarray "
    "jsonvaluearray jsonvalue getextract"
)
#: Functions that build a document or a struct out of their arguments.
_BUILDS = _names(
    "struct array map varmap jsonobject jsonarray jsonobjectagg jsonarrayagg "
    "jsonbobjectagg tuple json_object json_array json_build_object json_build_array "
    "jsonb_build_object jsonb_build_array json_group_array json_group_object "
    "row_to_json named_struct object_construct object_construct_keep_null row_pack "
    "json_agg jsonb_agg json_object_agg jsonb_object_agg objectagg struct_pack"
)
#: The same, where a value that is a document already is one still.
_CONVERTS = _names("to_json to_jsonb to_json_string")
#: DuckDB's functions that take a function, after the list in the first argument.
_TAKES_FUNCTION = _names(
    "list_transform list_apply apply array_transform array_apply list_filter "
    "array_filter filter list_reduce array_reduce reduce transform arrayfilter"
)
#: Where these stand on their own they mean a whole document of unknown shape.
_JSON_NAME = re.compile(r"json|variant|^object_", re.IGNORECASE)


def _name(node: exp.Expression) -> str:
    if isinstance(node, (exp.Anonymous, exp.AnonymousAggFunc)):
        return str(node.name or node.this).lower()
    return str(node.key).lower()


def _arguments(node: exp.Expression) -> list[Any]:
    """A function's arguments in order, however sqlglot holds them."""

    if isinstance(node, (exp.Anonymous, exp.AnonymousAggFunc)):
        return list(node.expressions)
    found = [node.args[k] for k in ("this", "expression", "path") if node.args.get(k)]
    # An older sqlglot puts Redshift's third argument here.
    if isinstance(node.args.get("only_json_types"), exp.Expression):
        found.append(node.args["only_json_types"])
    rest = node.args.get("expressions") or []
    return [*found, *(rest if isinstance(rest, list) else [rest])]


def _extraction(
    node: exp.Expression, name: str, arguments: list[Any], dialect: str
) -> list[Step] | None:
    """The steps to what ``node`` extracts from its first argument, or ``None``."""

    rest = arguments[1:]
    if name == "jsonvalue":
        return _path(node.args.get("path"), dialect)
    if name in ("jsonbexists", "jsonb_exists"):
        return [_keys(rest[:1])]
    if name in ("jsonbextract", "jsonbextractscalar"):
        given = rest[0] if rest else None
        if isinstance(given, exp.Literal) and given.is_string:
            return [_braces(given.name)]
        return [
            _keys(given.expressions)
            if isinstance(given, exp.Array)
            else Step((), NOT_LITERAL, True)
        ]
    if name == "getextract":
        return [_keys(rest[:1])]
    if name.startswith(("simplejson", "visitparam")):
        # They look for the name at any depth.
        return [Step((), UNSUPPORTED, True)]
    if name == "jsonextract" and isinstance(node, exp.Anonymous):
        return [_keys(rest[:-1])]  # ClickHouse's: the last argument is a type
    if name in _EXTRACTIONS and dialect in ("postgres", "redshift"):
        # An arrow or a function takes keys here, one each, never a path.
        if rest and isinstance(rest[0], exp.JSONPath):
            return [_segments(rest[0])]
        return [_keys(a for a in rest if not isinstance(a, exp.Boolean))]
    if name in _EXTRACTIONS:
        return _path(rest[0] if rest else None, dialect)
    if name in _BY_KEYS or (dialect == "clickhouse" and name == "jsontype"):
        keys = [a for a in rest if not isinstance(a, exp.Boolean)]
        return [_keys(keys)]
    if name in _BY_PATH and rest:
        return _path(rest[0], dialect)
    return None


def _special(
    node: exp.Expression, outer: Step, dialect: str
) -> Iterator[tuple[Any, list[Step]]]:
    """The children of ``node`` that are not simply used, each with its steps."""

    name = _name(node)
    arguments = _arguments(node)
    first = arguments[0] if arguments else None

    if isinstance(node, (exp.Case, exp.If)):
        for key in ("true", "false", "default"):
            yield node.args.get(key), [PASS]
        for branch in node.args.get("ifs") or []:
            yield branch, [PASS]
        return
    if name == "multiif":
        for at, argument in enumerate(arguments):
            if at % 2 or at == len(arguments) - 1:
                yield argument, [PASS]
        return
    if isinstance(node, exp.Coalesce) or name in ("ifnull", "nvl"):
        for argument in arguments:
            yield argument, [PASS]
        return
    if isinstance(node, exp.Is):
        null = isinstance(node.expression, exp.Null)
        yield node.this, [LOOK if null else USE]
        return
    if isinstance(node, exp.Count) and not isinstance(first, exp.Distinct):
        yield first, [LOOK]
        return
    if isinstance(node, (exp.Concat, exp.DPipe)) and (
        outer.state == PRESENCE and not outer.path
    ):
        # NULL exactly where a part is, so a test for it reads no more than that.
        for argument in arguments:
            yield argument, [PASS]
        return
    if isinstance(node, exp.Nullif) or (
        isinstance(node, exp.Trim) and node.args.get("expression") is None
    ):
        yield node.this, [PASS]
        return
    if isinstance(node, exp.Dot):
        if isinstance(node.expression, exp.Identifier):
            yield node.this, [Step((key_segment(node.expression.name),))]
        else:
            yield node.expression, [PASS]  # `safe.parse_json(x)`
        return
    if isinstance(node, exp.Bracket):
        yield node.this, [_bracket(item) for item in node.expressions]
        return
    if isinstance(node, exp.Unnest):
        for argument in node.expressions:
            yield argument, [ELEMENT]
        return
    if isinstance(node, exp.Explode):
        yield first, [ELEMENT]
        return
    if isinstance(node, exp.Kwarg):
        yield node.expression, [PASS]
        return
    if name in _VALIDITY:
        yield first, [LOOK]
        return

    found = _extraction(node, name, arguments, dialect)
    if found is None and arguments[1:] and (name in _COUNTS or name in _LOOKS):
        yield first, [Step((), UNKNOWN_FUNCTION, True)]
    elif name in _COUNTS:
        yield first, [then(step, COUNTED) for step in found or [Step(json=True)]]
    elif name in _LOOKS:
        yield first, [then(step, LOOK) for step in found or [PASS]]
    elif name == "jsonbcontainstopkey":
        yield first, [then(_keys(arguments[1:2]), LOOK)]
    elif found is not None:
        yield first, found
    elif name in _GATHERS:
        yield first, [Step(listed=True)]
    elif name in _PARSES:
        yield first, [PARSED]
    elif name in ("fromjson", "from_json"):
        yield first, [PARSED._replace(typed=True)]
    elif isinstance(node, exp.Cast):
        kind = node.args.get("to")
        step = Step(json=_of_type(kind, _JSON_TYPES), typed=_of_type(kind, _FIELDS))
        yield first, [step]
    elif name in _HANDS_ON:
        yield first, [PASS]
    elif name in _CONVERTS:
        # It writes a document out again, and quotes a text that holds one.
        yield first, [PASS if dialect in ("snowflake", "databricks") else BUILD]
    elif name in _BUILDS:
        for argument in arguments:
            yield argument, [BUILD]
    elif isinstance(node, exp.Func) and _JSON_NAME.search(name):
        yield first, [Step((), UNKNOWN_FUNCTION, True)]


def _of_type(kind: Any, names: frozenset[str]) -> bool:
    """Whether a type is one of ``names`` or holds one."""

    if not isinstance(kind, exp.DataType):
        return False
    named = str(getattr(kind.this, "value", kind.this)).lower()
    return named in names or any(_of_type(k, names) for k in kind.expressions)


def _bracket(item: Any) -> Step:
    if isinstance(item, exp.Slice):
        return Step((ELEMENTS,), listed=True)
    segment = _key(item)
    return Step((), NOT_LITERAL) if segment is None else Step((segment,))


def steps(
    node: exp.Expression, outer: Step, dialect: str
) -> Iterator[tuple[exp.Expression, Step]]:
    """Each child of ``node`` with the whole way from it to the value ``outer`` ends
    at. A child nothing here knows is used."""

    known: dict[int, list[Step]] = {}
    for child, taken in _special(node, outer, dialect):
        if isinstance(child, exp.Expression):
            known.setdefault(id(child), []).extend(taken)
    for child in node.iter_expressions():
        for step in known.get(id(child), (USE,)):
            yield child, then(step, outer)


# --- rows out of a list -----------------------------------------------------

#: Functions in a FROM that walk an object as well as an array, or name columns of
#: their own, with the places of the outputs that are a key or a position.
_WALKERS: dict[str, tuple[int, ...]] = {
    "json_each": (0,),
    "json_each_text": (0,),
    "jsonb_each": (0,),
    "jsonb_each_text": (0,),
    "json_array_elements": (),
    "json_array_elements_text": (),
    "jsonb_array_elements": (),
    "jsonb_array_elements_text": (),
    "json_object_keys": (0,),
    "jsonb_object_keys": (0,),
    "jsonkeys": (0,),
    "variant_explode": (0, 1),
    "variant_explode_outer": (0, 1),
    "posexplode": (0,),
    "posexplode_outer": (0,),
}
_KEY_COLUMNS = _names(
    "key index seq path pos id parent fullkey type rowid offset ordinality"
)
_VALUE_COLUMNS = _names("value atom unnest col element")


class Walk(NamedTuple):
    """How a function in a FROM reads its argument: the way to the list, the outputs
    that hold a key or a position, and whether it names columns of its own."""

    steps: tuple[Step, ...] = (USE,)
    keys: tuple[int, ...] = ()
    named: bool = False


def walk(call: exp.Expression, dialect: str) -> Walk:
    """How ``call`` turns its first argument into rows."""

    name = _name(call)
    arguments = _arguments(call)
    if isinstance(call, exp.Unnest):
        return Walk((PASS,), named=dialect != "bigquery")
    if name in ("json_tree", "jsonb_tree"):
        return Walk((Step((), UNSUPPORTED, True),), named=True)
    if name in _WALKERS:
        where = arguments[1] if len(arguments) > 1 else None
        found = (
            _path(where, dialect)
            if name.startswith("json") and where is not None
            else [Step(json=not name.startswith("posexplode"))]
        )
        return Walk(tuple(found), _WALKERS[name], True)
    if isinstance(call, exp.Explode) or name in ("explode_outer", "inline", "flatten"):
        given = {
            str(a.this.name).lower(): a.expression
            for a in call.expressions
            if isinstance(a, exp.Kwarg)
        }
        if given.get("recursive") is not None and given["recursive"].name != "false":
            return Walk((Step((), UNSUPPORTED, True),), named=True)
        path = given.get("path")
        found = _path(path, dialect) if path is not None else [PASS]
        if dialect == "snowflake":
            found = [step._replace(json=True) for step in found]
        return Walk(tuple(found), named=True)
    return Walk()


def walked(walk: Walk, names: list[str], key: str, spelled: str) -> tuple[Step, ...]:
    """The steps from the list to one output of the walk. ``names`` are its columns as
    the SQL names them; one not among them is a field of the element."""

    folded = key.casefold()
    if key in names:
        at = names.index(key)
        if at in walk.keys or (at and folded in ("offset", "ordinality")):
            return (COUNTED,)
        if walk.named and folded == "this":
            return (PASS,)
        if walk.named and len(names) > 5 and folded in _KEY_COLUMNS:
            return (COUNTED,)  # Snowflake's FLATTEN
        return (ELEMENT,)
    if walk.named and folded in _KEY_COLUMNS:
        return (COUNTED,)
    if walk.named and folded in _VALUE_COLUMNS:
        return (ELEMENT,)
    return (Step((ELEMENTS, key_segment(spelled))),)


# --- reading the SQL --------------------------------------------------------


def as_written(dialect: Dialect) -> Dialect:
    """``dialect``, leaving a path as the SQL writes it.

    What sqlglot makes of one depends on its version: an older one splits the key in
    ``payload ->> 'a.b'`` into two.
    """

    dialect.to_json_path = lambda path: path  # type: ignore[method-assign]
    return dialect


# --- arrows sqlglot reads as lambdas ----------------------------------------


def mend_arrows(tree: exp.Expression, dialect: str) -> None:
    """``f(payload -> 'a')`` read as the extraction it is.

    Where an arrow follows a bare name inside a call, sqlglot takes it for a lambda,
    and the column would be missing from what the call reads.
    """

    if dialect not in ("duckdb", "postgres"):
        return
    for node in list(tree.find_all(exp.Bracket)):
        # `doc #>> array['a', 'b']`, which an older sqlglot reads as a subscript.
        read, given = node.this, node.this.args.get("expression")
        if (
            isinstance(read, (exp.JSONBExtract, exp.JSONBExtractScalar))
            and isinstance(given, exp.Column)
            and given.sql().lower() == "array"
        ):
            read.set("expression", exp.Array(expressions=node.expressions))
            node.replace(read)
    for node in list(tree.find_all(exp.Lambda)):
        parameters, call = node.expressions, node.parent
        if len(parameters) != 1 or not isinstance(parameters[0], exp.Identifier):
            continue
        if (
            dialect == "duckdb"  # Postgres has no lambda at all
            and call is not None
            and _name(call) in _TAKES_FUNCTION
            and node is not _arguments(call)[0]
        ):
            continue
        body = node.this
        for name in list(body.find_all(exp.Identifier)):
            # Every other mention of the column was taken for the parameter too.
            held = name.parent
            if name.name != parameters[0].name or isinstance(held, exp.Column):
                continue
            if isinstance(held, exp.Dot) and held.expression is name:
                continue
            if name is not body:
                name.replace(exp.Column(this=name.copy()))
        leaf = body
        while not isinstance(leaf, (exp.Literal, exp.Column, exp.Paren)):
            if not isinstance(leaf.args.get("this"), exp.Expression):
                break
            leaf = leaf.this
        if not isinstance(leaf, (exp.Literal, exp.Column, exp.Paren)):
            continue
        step = _path(leaf, dialect)[0] if dialect == "duckdb" else _keys([leaf])
        found: Any = leaf.copy()
        if isinstance(leaf, exp.Literal) and step.state == HELD:
            found = _written(step)
        column = exp.Column(this=parameters[0].copy())
        read = exp.JSONExtract(this=column, expression=found)
        if leaf is body:
            node.replace(read)
        else:
            leaf.replace(read)
            node.replace(body)


def _written(step: Step) -> exp.JSONPath:
    parts: list[exp.Expression] = [exp.JSONPathRoot()]
    for segment in step.path:
        if segment == ELEMENTS:
            held: Any = exp.JSONPathWildcard() if step.listed else 0
            parts.append(exp.JSONPathSubscript(this=held))
        elif segment == MAP_VALUES:
            parts.append(exp.JSONPathKey(this=exp.JSONPathWildcard()))
        else:
            parts.append(exp.JSONPathKey(this=segment.removeprefix(KEY)))
    return exp.JSONPath(expressions=parts)


# --- comparing two paths ----------------------------------------------------


def _alike(one: str, other: str) -> bool:
    if one in (ELEMENTS, MAP_VALUES) or other in (ELEMENTS, MAP_VALUES):
        return True
    return one.casefold() == other.casefold()


def touches(read: Path, state: str, moved: Path) -> bool:
    """Whether a read at ``read`` depends on what is at ``moved``: at it, below it, or
    above it where more than presence was read.

    Where the two could name one place they are taken to: a list's elements and a map's
    values match any key, and case is not told apart, as some warehouses do not.
    """

    if not all(_alike(a, b) for a, b in zip(read, moved, strict=False)):
        return False
    return len(read) >= len(moved) or state != PRESENCE


__all__ = [
    "BUILD",
    "BUILT",
    "COUNTED",
    "ELEMENT",
    "HELD",
    "PASS",
    "PLACES",
    "PRESENCE",
    "REASONS",
    "USE",
    "USED",
    "Step",
    "Walk",
    "as_written",
    "key_segment",
    "mend_arrows",
    "steps",
    "then",
    "touches",
    "walk",
    "walked",
]
