import plotly.express as px


def plot_abr_acos_gap(pdf):
    return px.bar(
        pdf.sort_values("abr_acos_gap"),
        x="abr_acos_gap",
        y="discom_name",
        color="abr_acos_gap",
        color_continuous_scale="RdYlGn",
        title="DISCOM Tariff Cost-Recovery Gap (ABR - ACoS in Rs/kWh)",
    )
