"""What the database is asked to check when it keeps tenants apart by itself."""

import re
from dataclasses import dataclass
from typing import Final

from fairlane.errors import ConfigurationError

_SETTING: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+")


@dataclass(frozen=True, slots=True, kw_only=True)
class TenantGuard:
    """Shows one database user only the rows of the tenant that its transaction names.

    Pass it to ``Client.migrate``. Only PostgreSQL can do it.
    """

    user: str
    """The database user to guard. It must exist and must not own the tables."""
    setting: str
    """The PostgreSQL setting that names the tenant, such as ``app.tenant``."""
    unset_means_all: bool = False
    """What the user sees while the setting is not set or empty: nothing, or every tenant."""

    def __post_init__(self) -> None:
        if not self.user:
            raise ConfigurationError("The tenant guard needs the name of a database user.")
        if not _SETTING.fullmatch(self.setting):
            raise ConfigurationError(
                f"The setting {self.setting!r} cannot name the tenant. Use two names of letters, "
                "digits and underscores with a dot between them, such as app.tenant."
            )
