"""A deliberately bounded Cypher-like read language over GraphOperations.

Raw engine queries keep their original syntax. This language never concatenates
user data into native statements, and rejects unsupported clauses up front.
"""

import ast
import itertools
import re
from dataclasses import dataclass, field

from ..utils.exceptions import ValidationError
from .operations import _ALL, _sort_value
from .query_sanitize import sanitize_limit

_NAME = re.compile(r"[A-Za-z_]\w*", re.ASCII)
_TOKEN = re.compile(
    r"""\s+|->|<-|==|\$[A-Za-z_]\w*|[A-Za-z_]\w*|"""
    r"""-?\d+(?:\.\d+)?|'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|[():{},.=\[\]*;-]""",
    re.ASCII,
)


@dataclass
class Pattern:
    alias: str
    label: str | None = None
    equals: dict = field(default_factory=dict)


class _Parser:
    def __init__(self, query, parameters):
        self.tokens = []
        index = 0
        while index < len(query):
            match = _TOKEN.match(query, index)
            if not match:
                raise ValidationError(
                    f"Unsupported portable query token at offset {index}"
                )
            token = match[0]
            if not token.isspace():
                self.tokens.append(token)
            index = match.end()
        self.index = 0
        self.parameters = parameters

    def take(self, expected):
        if (
            self.index < len(self.tokens)
            and self.tokens[self.index].upper() == expected
        ):
            self.index += 1
            return True
        return False

    def expect(self, expected):
        if not self.take(expected):
            raise ValidationError(f"Portable graph query expected {expected}")

    def pop(self):
        if self.index == len(self.tokens):
            raise ValidationError("Unexpected end of portable graph query")
        token = self.tokens[self.index]
        self.index += 1
        return token

    def name(self):
        token = self.pop()
        if not _NAME.fullmatch(token):
            raise ValidationError("Portable graph query expected an identifier")
        return token

    def value(self):
        token = self.pop()
        if token.startswith("$"):
            if token[1:] not in self.parameters:
                raise ValidationError(f"Missing graph query parameter {token}")
            value = self.parameters[token[1:]]
        elif token.upper() in {"TRUE", "FALSE"}:
            value = token.upper() == "TRUE"
        elif token.upper() == "NULL":
            value = None
        else:
            try:
                value = ast.literal_eval(token)
            except (SyntaxError, ValueError) as exc:
                raise ValidationError(
                    "Portable graph query expected a scalar literal"
                ) from exc
        if not isinstance(value, (str, int, float, bool)) and value is not None:
            raise ValidationError("Portable graph query values must be scalars")
        return value

    def pattern(self, open_token, close_token):
        self.expect(open_token)
        alias = self.name()
        label = self.name() if self.take(":") else None
        properties = {}
        if self.take("{"):
            while True:
                key = self.name()
                self.expect(":")
                self.add_filter(properties, key, self.value())
                if not self.take(","):
                    break
            self.expect("}")
        self.expect(close_token)
        return Pattern(alias, label, properties)

    @staticmethod
    def add_filter(filters, key, value):
        if key in filters:
            raise ValidationError("Repeated portable query predicate")
        # Cypher's equality to null is unknown, not a missing-value predicate.
        if value is None:
            raise ValidationError("Portable equality to null is unsupported")
        filters[key] = value

    def field(self):
        var = self.name()
        return (var, self.name()) if self.take(".") else (var, None)

    def parse(self):
        self.expect("MATCH")
        left = self.pattern("(", ")")
        edge = right = None
        direction = "both"
        if self.take("<-"):
            direction = "in"
            edge = self.pattern("[", "]")
            self.expect("-")
            right = self.pattern("(", ")")
        elif self.take("-"):
            edge = self.pattern("[", "]")
            if self.take("->"):
                direction = "out"
            else:
                self.expect("-")
            right = self.pattern("(", ")")
        patterns = {p.alias: p for p in (left, edge, right) if p}
        if edge is not None and len(patterns) != 3:
            raise ValidationError("Portable graph pattern aliases must be distinct")
        if self.take("WHERE"):
            while True:
                alias, key = self.field()
                if alias not in patterns or key is None:
                    raise ValidationError("Portable WHERE requires a bound property")
                if not self.take("=="):
                    self.expect("=")
                self.add_filter(patterns[alias].equals, key, self.value())
                if not self.take("AND"):
                    break
        self.expect("RETURN")
        fields = []
        distinct = self.take("DISTINCT")
        count = self.take("COUNT")
        if count:
            self.expect("(")
            self.expect("*")
            self.expect(")")
            fields.append((self.name() if self.take("AS") else "count(*)", None))
        else:
            while True:
                alias, key = self.field()
                if alias not in patterns:
                    raise ValidationError(f"Unknown graph query alias: {alias}")
                name = (
                    self.name()
                    if self.take("AS")
                    else f"{alias}.{key}" if key else alias
                )
                fields.append((name, (alias, key)))
                if not self.take(","):
                    break
        keys = [name for name, _ in fields]
        if len(set(keys)) != len(keys):
            raise ValidationError("Portable projection names must be distinct")
        order = None
        descending = False
        if self.take("ORDER"):
            if count:
                raise ValidationError("Portable count does not accept ORDER BY")
            self.expect("BY")
            order = self.field()
            if (order[0] not in patterns or order[1] is None) and (
                order[0] not in keys or order[1] is not None
            ):
                raise ValidationError(
                    "Portable ORDER BY requires a property or projection"
                )
            descending = self.take("DESC")
            if not descending:
                self.take("ASC")
        limit = (
            sanitize_limit(self.value())
            if self.take("LIMIT")
            else (_ALL if count else 100)
        )
        self.take(";")
        if self.index != len(self.tokens):
            raise ValidationError(
                f"Unsupported portable query clause: {self.tokens[self.index]}"
            )
        return (
            left,
            edge,
            right,
            direction,
            fields,
            distinct,
            count,
            order,
            descending,
            limit,
        )


def _matches(record, pattern, *, edge=False):
    labels = [record["type"]] if edge else record["labels"]
    return (pattern.label is None or pattern.label in labels) and all(
        record["properties"].get(key) == value for key, value in pattern.equals.items()
    )


def _rows(ops, left, edge, right, direction, candidate_limit):
    # Prefer a filtered endpoint to an unrestricted scan when traversing.
    root = right if edge and right.equals and not left.equals else left
    other = left if root is right else right
    if root is right:
        direction = {"in": "out", "out": "in", "both": "both"}[direction]
    # "id" is a property. It need not be globally unique in raw graphs, so
    # resolve it as a matching predicate rather than picking one candidate.
    for item in ops.find_nodes(root.label, root.equals, limit=candidate_limit):
        if edge is None:
            yield {root.alias: item}
        else:
            for node, relationship in ops.related(item, edge.label, direction):
                if _matches(node, other) and _matches(relationship, edge, edge=True):
                    yield {
                        root.alias: item,
                        other.alias: node,
                        edge.alias: relationship,
                    }


def _project(row, field):
    alias, prop = field
    record = row[alias]
    if prop is None:
        return record["properties"].copy()
    return record["properties"].get(prop)


def execute_portable_read(ops, query, parameters):
    """Return identical records and column names from either supported backend."""
    if not ops.supports_business_operations:
        raise ValidationError(
            "Portable queries currently support Neo4j and NebulaGraph"
        )
    left, edge, right, direction, fields, distinct, count, order, desc, limit = _Parser(
        query, parameters
    ).parse()
    rows = _rows(
        ops,
        left,
        edge,
        right,
        direction,
        limit if edge is None and not (count or order or distinct) else _ALL,
    )
    if limit == 0:
        records = []
    elif count:
        if distinct:
            raise ValidationError("DISTINCT count(*) is not supported")
        records = [{fields[0][0]: sum(1 for _ in rows)}]
    else:

        def project_rows():
            seen = set()
            import json

            for row in rows:
                record = {name: _project(row, field) for name, field in fields}
                if distinct:
                    signature = json.dumps(record, sort_keys=True, default=str)
                    if signature in seen:
                        continue
                    seen.add(signature)
                sort = None
                if order:
                    sort = (
                        record.get(order[0])
                        if order[1] is None
                        else _project(row, order)
                    )
                yield record, sort

        if order:
            projected = list(project_rows())
            present = [r for r in projected if r[1] is not None]
            absent = [r for r in projected if r[1] is None]
            present.sort(key=lambda r: _sort_value(r[1]), reverse=desc)
            records = [
                r[0] for r in itertools.islice(itertools.chain(present, absent), limit)
            ]
        else:
            records = [r[0] for r in itertools.islice(project_rows(), limit)]
    return {"success": True, "records": records, "keys": [name for name, _ in fields]}
