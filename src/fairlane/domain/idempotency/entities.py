"""What makes two submissions the same request."""

import hashlib
import json

from fairlane.domain.jobs.entities import JobSubmission


def fingerprint(submission: JobSubmission) -> str:
    """Digest the parts of a submission that define the work.

    The payload, its version, the ordering key and the owner count. Priority, lane, resources and
    due time do not, because a release may change those defaults and a repeated request often
    recomputes its delay. A replay returns the original job with its original timing.
    """
    parts: list[int | str | None] = [
        submission.payload_version,
        submission.payload,
        submission.ordering_key,
    ]
    if submission.owner is not None:
        parts.append(submission.owner)
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()
