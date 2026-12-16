"""SQL Server pieces an application may create itself. Needs ``fairlane[sqlserver]``."""

from fairlane.infrastructure.persistence.sqlserver import SqlServerPool

__all__ = ["SqlServerPool"]
