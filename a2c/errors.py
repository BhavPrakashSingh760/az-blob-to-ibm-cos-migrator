"""Exception hierarchy used across the tool."""


class MigrationError(Exception):
    """Base class for all tool errors."""


class ConfigError(MigrationError):
    """Invalid or incomplete configuration."""


class PreflightError(MigrationError):
    """A pre-migration validation check failed."""


class TransientError(MigrationError):
    """A failure that is worth retrying (network, throttling, 5xx)."""


class SourceChangedError(MigrationError):
    """The source blob changed while it was being copied (ETag mismatch)."""


class IntegrityError(MigrationError):
    """Destination data does not match the source."""


class DestinationExistsError(MigrationError):
    """Destination object exists, is not known-good, and overwrite is disabled."""
