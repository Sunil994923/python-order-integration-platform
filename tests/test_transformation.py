import pytest

from app.config.settings import Settings
from app.models.schemas import OrderCreateRequest, OrderItemRequest
from app.services.transformation import TransformationError, transform_to_wms


def _order(warehouse: str = "BAROTA") -> OrderCreateRequest:
    return OrderCreateRequest(
        order_id="ORD1001",
        customer="John",
        warehouse=warehouse,
        items=[OrderItemRequest(sku="SKU101", quantity=5, price=200.0)],
    )


def test_transform_maps_warehouse_and_lines():
    settings = Settings(warehouse_map={"BAROTA": "80679"})
    result = transform_to_wms(_order(), settings)
    assert result.document_type == "WAREHOUSE_ORDER"
    assert result.external_reference == "ORD1001"
    assert result.warehouse_id == "80679"
    assert result.order_lines[0].item_code == "SKU101"
    assert result.order_lines[0].ordered_quantity == 5
    assert result.order_lines[0].unit_price == 200.0


def test_transform_rejects_unknown_warehouse():
    settings = Settings(warehouse_map={"BAROTA": "80679"})
    with pytest.raises(TransformationError, match="Unknown warehouse"):
        transform_to_wms(_order("UNKNOWN"), settings)
