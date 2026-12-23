"""Coordinate incremental detection, processing, and watermark commits."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pandas as pd

from freshroute.incremental.change_detector import (
    IncrementalBatch,
    IncrementalChangeDetector,
)
from freshroute.incremental.watermark_manager import WatermarkManager


@dataclass(frozen=True)
class IncrementalProcessingResult:
    """Summary of one incremental processing operation."""

    batch: IncrementalBatch
    processed: bool
    committed_watermark: Any
    processor_result: Any = None


class IncrementalProcessingCoordinator:
    """Process selected records and commit watermarks after success."""

    def __init__(
        self,
        watermark_manager: WatermarkManager,
        detector: IncrementalChangeDetector | None = None,
    ):
        self.watermark_manager = watermark_manager
        self.detector = detector or IncrementalChangeDetector()

    def process(
        self,
        dataset: str,
        dataframe: pd.DataFrame,
        processor: Callable[[pd.DataFrame], Any],
        lookback: timedelta = timedelta(0),
    ) -> IncrementalProcessingResult:
        """Detect and process records before advancing the watermark.

        The processor must be idempotent because a failure between writing
        output and committing the watermark can cause records to be replayed.
        Processor exceptions propagate, and the watermark is not advanced.
        """
        if not callable(processor):
            raise ValueError("Processor must be callable.")

        previous_watermark = self.watermark_manager.get_watermark(dataset)

        batch = self.detector.detect(
            dataset=dataset,
            dataframe=dataframe,
            watermark=previous_watermark,
            lookback=lookback,
        )

        if batch.records.empty:
            return IncrementalProcessingResult(
                batch=batch,
                processed=False,
                committed_watermark=previous_watermark,
            )

        # Run downstream processing before changing durable checkpoint state.
        processor_result = processor(batch.records)

        candidate_watermark = batch.candidate_watermark
        committed_watermark = previous_watermark

        if candidate_watermark is not None and (
            previous_watermark is None or candidate_watermark > previous_watermark
        ):
            committed_watermark = self.watermark_manager.advance(
                dataset=dataset,
                timestamp=candidate_watermark,
                expected_previous=previous_watermark,
            )

        return IncrementalProcessingResult(
            batch=batch,
            processed=True,
            committed_watermark=committed_watermark,
            processor_result=processor_result,
        )
