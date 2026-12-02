from src.utils.cleaning_helpers import to_snake_case


def test_to_snake_case_headers():
    assert to_snake_case("AT&C Loss %") == "atandc_loss_pct"
    assert to_snake_case("ABR (Rs/kWh)") == "abr_rs_kwh"
