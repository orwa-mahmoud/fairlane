# Fairlane

Fair, resource-aware background jobs for asyncio on the database you already run.

Fairlane keeps jobs in your application's own database. SQLite works with the standard library
alone. Each server database needs one driver, installed through an extra:

| Backend | Install |
| --- | --- |
| SQLite | `fairlane` |
| PostgreSQL | `fairlane[postgres]` |
| MySQL | `fairlane[mysql]` |
| SQL Server | `fairlane[sqlserver]` |

The `fairlane[redis]` extra adds the optional Redis client.

Check an installation with `fairlane doctor`, and one backend's driver with
`fairlane doctor --backend postgres`.
