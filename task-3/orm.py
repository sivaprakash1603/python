"""
Custom ORM (Object-Relational Mapper)
Lightweight ORM built with Python metaclasses, descriptors, and SQLite.
"""

import sqlite3
import os
from typing import Any, Dict, List, Optional, Tuple, Type
from pathlib import Path


# ============================================================================
# Custom Exceptions
# ============================================================================

class ORMException(Exception):
    """Base exception for ORM-related errors."""
    pass


class ValidationError(ORMException):
    """Raised when field validation fails."""
    pass


class FieldError(ORMException):
    """Raised for field-related errors."""
    pass


class MultipleObjectsReturned(ORMException):
    """Raised when query returns multiple objects but one was expected."""
    pass


class DoesNotExist(ORMException):
    """Raised when query returns no results."""
    pass


# ============================================================================
# Database Connection Helper
# ============================================================================

class Database:
    """Global database connection manager."""
    _conn = None
    _db_path = "db.sqlite3"

    @classmethod
    def get_connection(cls):
        """Get or create SQLite connection."""
        if cls._conn is None:
            cls._conn = sqlite3.connect(cls._db_path)
            cls._conn.row_factory = sqlite3.Row
        return cls._conn

    @classmethod
    def execute(cls, sql: str, params: Tuple = ()) -> sqlite3.Cursor:
        """Execute SQL statement."""
        conn = cls.get_connection()
        cursor = conn.cursor()
        cursor.execute(sql, params)
        conn.commit()
        return cursor

    @classmethod
    def fetchall(cls, sql: str, params: Tuple = ()) -> List[sqlite3.Row]:
        """Fetch all results."""
        conn = cls.get_connection()
        cursor = conn.cursor()
        cursor.execute(sql, params)
        return cursor.fetchall()

    @classmethod
    def fetchone(cls, sql: str, params: Tuple = ()) -> Optional[sqlite3.Row]:
        """Fetch single result."""
        conn = cls.get_connection()
        cursor = conn.cursor()
        cursor.execute(sql, params)
        return cursor.fetchone()


# ============================================================================
# Field Descriptors
# ============================================================================

class Field:
    """Base field descriptor with validation support."""

    def __init__(
        self,
        max_length: Optional[int] = None,
        nullable: bool = False,
        unique: bool = False,
        default: Any = None,
    ):
        self.max_length = max_length
        self.nullable = nullable
        self.unique = unique
        self.default = default
        self.name = None  # Set by __set_name__
        self.field_type = "TEXT"  # Override in subclasses

    def __set_name__(self, owner, name: str):
        """Called when descriptor is assigned to a class attribute."""
        self.name = name

    def __get__(self, obj: Any, objtype: Optional[Type] = None) -> Any:
        """Get field value from instance."""
        if obj is None:
            return self  # Accessing from class, return descriptor itself
        return obj.__dict__.get(self.name, self.default)

    def __set__(self, obj: Any, value: Any):
        """Set field value on instance with validation."""
        self.validate(value)
        obj.__dict__[self.name] = value

    def validate(self, value: Any):
        """Override in subclasses for type-specific validation."""
        if value is None:
            if not self.nullable and self.default is None:
                raise ValidationError(f"Field '{self.name}' cannot be null")
        elif self.max_length and isinstance(value, str):
            if len(value) > self.max_length:
                raise ValidationError(
                    f"Field '{self.name}' max length is {self.max_length}, got {len(value)}"
                )

    def get_sql_definition(self) -> str:
        """Generate SQL column definition."""
        parts = [self.name, self.field_type]
        if not self.nullable and self.default is None:
            parts.append("NOT NULL")
        if self.unique:
            parts.append("UNIQUE")
        return " ".join(parts)

    def to_python(self, value: Any) -> Any:
        """Convert database value to Python type."""
        return value

    def to_db(self, value: Any) -> Any:
        """Convert Python value to database representation."""
        return value


class CharField(Field):
    """String field with max_length constraint."""

    def __init__(self, max_length: int = 255, **kwargs):
        super().__init__(max_length=max_length, **kwargs)
        self.field_type = f"VARCHAR({max_length})"

    def validate(self, value: Any):
        """Validate string type and length."""
        if value is not None and not isinstance(value, str):
            raise ValidationError(f"Field '{self.name}' must be a string")
        super().validate(value)


class IntegerField(Field):
    """Integer field."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.field_type = "INTEGER"

    def validate(self, value: Any):
        """Validate integer type."""
        if value is not None and not isinstance(value, int):
            raise ValidationError(f"Field '{self.name}' must be an integer")
        super().validate(value)

    def to_python(self, value: Any) -> Optional[int]:
        """Convert to int if not None."""
        return int(value) if value is not None else None


class ForeignKey(Field):
    """Foreign key relationship field."""

    def __init__(self, to_model: Type, related_name: Optional[str] = None, **kwargs):
        super().__init__(**kwargs)
        self.to_model = to_model
        self.related_name = related_name
        self.field_type = "INTEGER"

    def __set_name__(self, owner, name: str):
        """Called when descriptor is assigned to a class attribute."""
        super().__set_name__(owner, name)
        self._related_accessor_name = f"_{name}_related"

    def __get__(self, obj: Any, objtype: Optional[Type] = None) -> Any:
        """Get related object (lazy-loaded)."""
        if obj is None:
            return self
        fk_id = obj.__dict__.get(self.name)
        if fk_id is None:
            return None
        # Lazy load the related object
        related_obj = self.to_model.filter(id=fk_id).first()
        return related_obj

    def get_sql_definition(self) -> str:
        """Generate SQL column definition with foreign key constraint."""
        parts = [self.name, self.field_type]
        if not self.nullable and self.default is None:
            parts.append("NOT NULL")
        # Add foreign key constraint
        target_table = self.to_model._get_table_name()
        parts.append(f"REFERENCES {target_table}(id)")
        return " ".join(parts)


# ============================================================================
# Model Metaclass
# ============================================================================

class ModelMetaclass(type):
    """Metaclass for database models."""

    def __new__(mcs, name: str, bases: Tuple, namespace: Dict):
        """Create new model class."""
        # Don't process the base Model class itself
        if name == "Model" and not bases:
            return super().__new__(mcs, name, bases, namespace)

        # Collect field descriptors
        fields = {}
        for key, value in list(namespace.items()):
            if isinstance(value, Field):
                fields[key] = value

        # Store metadata
        namespace["_meta"] = type(
            "Meta",
            (),
            {
                "fields": fields,
                "table_name": name.lower(),
            },
        )

        # Create the class
        cls = super().__new__(mcs, name, bases, namespace)

        # Set the manager as a class attribute
        cls._manager = Manager(cls)

        # Add reverse relationships if this model has ForeignKeys
        for field_name, field in fields.items():
            if isinstance(field, ForeignKey):
                _add_reverse_relationship(field.to_model, cls, field)

        return cls

    @property
    def objects(cls):
        """Manager instance for accessing QuerySet methods."""
        if not hasattr(cls, '_manager'):
            cls._manager = Manager(cls)
        return cls._manager

    def filter(cls, **kwargs):
        """Delegate filter() calls directly on model class."""
        return cls.objects.filter(**kwargs)

    def all(cls):
        """Delegate all() calls directly on model class."""
        return cls.objects.all()


def _add_reverse_relationship(related_model: Type, source_model: Type, fk_field: ForeignKey):
    """Add reverse relationship descriptor to related model."""
    if fk_field.related_name:
        reverse_name = fk_field.related_name

        def reverse_getter(self):
            """Get all related objects."""
            source_table = source_model._get_table_name()
            fk_col_name = fk_field.name
            return source_model.filter(**{f"{fk_col_name}": self.id}).all()

        # Create a property for the reverse relationship
        setattr(related_model, reverse_name, property(reverse_getter))


# ============================================================================
# Base Model Class
# ============================================================================

class Model(metaclass=ModelMetaclass):
    """Base class for all ORM models."""

    id: Optional[int] = None
    _meta = None

    def __init__(self, **kwargs):
        """Initialize model instance."""
        for field_name, value in kwargs.items():
            if field_name not in self._meta.fields:
                raise FieldError(f"Unknown field: {field_name}")
            setattr(self, field_name, value)

    def __repr__(self) -> str:
        """String representation of model instance."""
        fields_str = ", ".join(
            f"{name}={repr(getattr(self, name, None))}"
            for name in self._meta.fields.keys()
        )
        id_str = f"id={self.id}, " if self.id else ""
        return f"{self.__class__.__name__}({id_str}{fields_str})"

    @classmethod
    def _get_table_name(cls) -> str:
        """Get the table name for this model."""
        return cls._meta.table_name

    @classmethod
    def _get_fields_for_sql(cls) -> List[str]:
        """Get SQL column definitions for all fields."""
        columns = ["id INTEGER PRIMARY KEY AUTOINCREMENT"]
        for field_name, field in cls._meta.fields.items():
            columns.append(field.get_sql_definition())
        return columns

    @classmethod
    def _create_table_sql(cls) -> str:
        """Generate CREATE TABLE SQL."""
        table = cls._get_table_name()
        columns = cls._get_fields_for_sql()
        sql = f"CREATE TABLE IF NOT EXISTS {table} (\n"
        sql += ",\n".join(f"  {col}" for col in columns)
        sql += "\n);"
        return sql

    @classmethod
    def create_table(cls):
        """Create table in database."""
        sql = cls._create_table_sql()
        print(f"SQL: {sql}")
        Database.execute(sql)
        print(f"Table '{cls._get_table_name()}' created.")

    def _insert_sql(self) -> Tuple[str, List]:
        """Generate INSERT SQL and values."""
        table = self._get_table_name()
        fields = []
        values = []
        placeholders = []

        for field_name, field in self._meta.fields.items():
            # For ForeignKey, get the raw ID value from __dict__, not via descriptor
            if isinstance(field, ForeignKey):
                value = self.__dict__.get(field_name, None)
            else:
                value = getattr(self, field_name, None)
            if value is not None:
                fields.append(field_name)
                values.append(field.to_db(value))
                placeholders.append("?")

        sql = f"INSERT INTO {table} ({', '.join(fields)}) VALUES ({', '.join(placeholders)});"
        return sql, values

    def _update_sql(self) -> Tuple[str, List]:
        """Generate UPDATE SQL and values."""
        table = self._get_table_name()
        updates = []
        values = []

        for field_name, field in self._meta.fields.items():
            # For ForeignKey, get the raw ID value from __dict__, not via descriptor
            if isinstance(field, ForeignKey):
                value = self.__dict__.get(field_name, None)
            else:
                value = getattr(self, field_name, None)
            updates.append(f"{field_name} = ?")
            values.append(field.to_db(value))

        values.append(self.id)
        sql = f"UPDATE {table} SET {', '.join(updates)} WHERE id = ?;"
        return sql, values

    def _delete_sql(self) -> Tuple[str, List]:
        """Generate DELETE SQL."""
        table = self._get_table_name()
        sql = f"DELETE FROM {table} WHERE id = ?;"
        return sql, [self.id]

    def save(self):
        """Save instance to database (INSERT or UPDATE)."""
        # Validate all fields
        for field_name, field in self._meta.fields.items():
            value = getattr(self, field_name, None)
            field.validate(value)

        if self.id is None:
            # INSERT
            sql, values = self._insert_sql()
            cursor = Database.execute(sql, values)
            self.id = cursor.lastrowid
        else:
            # UPDATE
            sql, values = self._update_sql()
            Database.execute(sql, values)

        print(f"SQL: {sql}")
        print(f"Record saved: {self}")

    def delete(self):
        """Delete instance from database."""
        if self.id is None:
            raise FieldError("Cannot delete unsaved record")
        sql, values = self._delete_sql()
        Database.execute(sql, values)
        print(f"SQL: {sql}")
        print(f"Record deleted: {self}")
        self.id = None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "Model":
        """Create model instance from database row."""
        instance = cls()
        instance.id = row["id"]
        for field_name, field in cls._meta.fields.items():
            if field_name in row.keys():
                value = field.to_python(row[field_name])
                setattr(instance, field_name, value)
        return instance




# ============================================================================
# Query Builder & Manager
# ============================================================================

class QuerySet:
    """Query builder for chaining filter, order_by, and result operations."""

    def __init__(self, model: Type[Model]):
        """Initialize QuerySet for a model."""
        self.model = model
        self.table = model._get_table_name()
        self.conditions = []
        self.order_by_clause = ""
        self.limit_clause = ""

    def filter(self, **kwargs) -> "QuerySet":
        """Add WHERE conditions with lookup operators."""
        for field_lookup, value in kwargs.items():
            # Parse lookup: "age__gte" -> field="age", op="gte"
            if "__" in field_lookup:
                field_name, operator = field_lookup.split("__", 1)
            else:
                field_name, operator = field_lookup, "exact"

            # Validate field exists (id is always allowed)
            if field_name != "id" and field_name not in self.model._meta.fields:
                raise FieldError(f"Unknown field: {field_name}")

            # Map operator to SQL
            op_map = {
                "exact": "=",
                "gte": ">=",
                "lte": "<=",
                "gt": ">",
                "lt": "<",
            }
            sql_op = op_map.get(operator)
            if not sql_op:
                raise FieldError(f"Unknown operator: {operator}")

            # Add condition
            self.conditions.append((field_name, sql_op, value))

        return self  # Enable chaining

    def order_by(self, *fields: str) -> "QuerySet":
        """Add ORDER BY clause (prefix '-' for DESC)."""
        order_clauses = []
        for field in fields:
            if field.startswith("-"):
                field_name = field[1:]
                direction = "DESC"
            else:
                field_name = field
                direction = "ASC"

            if field_name not in self.model._meta.fields and field_name != "id":
                raise FieldError(f"Unknown field for ordering: {field_name}")

            order_clauses.append(f"{field_name} {direction}")

        self.order_by_clause = ", ".join(order_clauses)
        return self  # Enable chaining

    def _build_sql(self) -> Tuple[str, List]:
        """Build complete SELECT SQL and parameters."""
        sql = f"SELECT * FROM {self.table}"
        params = []

        # WHERE clause
        if self.conditions:
            where_parts = []
            for field_name, sql_op, value in self.conditions:
                where_parts.append(f"{field_name} {sql_op} ?")
                params.append(value)
            sql += " WHERE " + " AND ".join(where_parts)

        # ORDER BY clause
        if self.order_by_clause:
            sql += f" ORDER BY {self.order_by_clause}"

        # LIMIT clause
        if self.limit_clause:
            sql += f" LIMIT {self.limit_clause}"

        sql += ";"
        return sql, params

    def all(self) -> List[Model]:
        """Execute query and return all results."""
        sql, params = self._build_sql()
        print(f"SQL: {sql}")
        rows = Database.fetchall(sql, params)
        return [self.model.from_row(row) for row in rows]

    def first(self) -> Optional[Model]:
        """Execute query and return single result or None."""
        self.limit_clause = "1"
        sql, params = self._build_sql()
        print(f"SQL: {sql}")
        row = Database.fetchone(sql, params)
        return self.model.from_row(row) if row else None

    def exists(self) -> bool:
        """Check if query returns any results."""
        return self.first() is not None


class Manager:
    """Manager for accessing QuerySet methods on model class."""

    def __init__(self, model: Type[Model]):
        """Initialize manager for a model."""
        self.model = model

    def filter(self, **kwargs) -> QuerySet:
        """Create QuerySet with filter conditions."""
        return QuerySet(self.model).filter(**kwargs)

    def all(self) -> List[Model]:
        """Get all records."""
        return QuerySet(self.model).all()

    def get(self, **kwargs) -> Model:
        """Get single record, raise if not found or multiple found."""
        qs = QuerySet(self.model).filter(**kwargs)
        result = qs.first()
        if result is None:
            raise DoesNotExist(f"No {self.model.__name__} found with {kwargs}")
        return result
