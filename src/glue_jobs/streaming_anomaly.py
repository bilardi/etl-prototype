"""Entrypoint script uploaded to S3 as Glue script_location for the streaming job."""

from glue_common.streaming_anomaly_main import (
    _cli_entrypoint,  # pyright: ignore[reportPrivateUsage]
)

if __name__ == "__main__":
    _cli_entrypoint()
