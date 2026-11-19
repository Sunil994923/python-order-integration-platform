"""JSON-to-JSON transformation from e-commerce order to simulated WMS format."""

from __future__ import annotations

from app.config import Settings
from app.models.schemas import OrderCreateRequest, WmsOrderLine, WmsOrderPayload


class TransformationError(ValueError):
    """Raised when source data cannot be mapped to a warehouse order."""


def transform_to_wms(order: OrderCreateRequest, settings: Settings) -> WmsOrderPayload:
    warehouse_id = settings.warehouse_map.get(order.warehouse.upper())
    if not warehouse_id:
        allowed = ", ".join(sorted(settings.warehouse_map.keys()))
        raise TransformationError(
            f"Unknown warehouse '{order.warehouse}'. Allowed values: {allowed}"
        )

    return WmsOrderPayload(
        document_type="WAREHOUSE_ORDER",
        external_reference=order.order_id,
        warehouse_id=warehouse_id,
        order_lines=[
            WmsOrderLine(
                item_code=item.sku,
                ordered_quantity=item.quantity,
                unit_price=item.price,
            )
            for item in order.items
        ],
    )
