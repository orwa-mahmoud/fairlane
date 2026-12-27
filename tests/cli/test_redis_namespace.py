"""The command line reads the Redis namespace the same way an application does."""

from cli.test_commands import Operator
from support.databases import Database


async def test_wrong_redis_namespace_is_refused_with_the_variable_to_correct(
    database: Database,
) -> None:
    await Operator(database.url).ok("migrate")
    operator = Operator(
        database.url,
        FAIRLANE_REDIS_URL="redis://localhost",
        FAIRLANE_REDIS_NAMESPACE=" shops",
    )
    result = await operator.run("check")
    assert result.code == 2
    assert "FAIRLANE_REDIS_NAMESPACE" in result.err
