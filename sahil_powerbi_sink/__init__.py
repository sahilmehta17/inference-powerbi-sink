"""Roboflow Workflows plugin: Power BI sink.

Exposes ``load_blocks()`` so the Workflows execution engine can discover the
block when this package is listed in the ``WORKFLOWS_PLUGINS`` environment
variable, e.g.::

    export WORKFLOWS_PLUGINS=sahil_powerbi_sink
"""

from typing import List, Type

from inference.core.workflows.prototypes.block import WorkflowBlock

from sahil_powerbi_sink.power_bi_sink import PowerBISinkBlockV1

__version__ = "0.1.0"


def load_blocks() -> List[Type[WorkflowBlock]]:
    return [PowerBISinkBlockV1]
