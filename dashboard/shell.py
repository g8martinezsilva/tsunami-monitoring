"""Page frame shared by the dashboard views: header, Gold publication store and the Refresh button.

The views (governance and storytelling) only build their content and their own callbacks. They all
read one Gold cache and react to the "gold-stamp" store, which this module updates when Refresh finds
a newer Gold pair. The views can run inside the single monitoring app (dashboard/app.py, port 8050)
or each one on its own.
"""

import dash_bootstrap_components as dbc
from dash import Input, Output, State, callback, dcc, html
from dash.exceptions import PreventUpdate

from dashboard import theme
from dashboard.gold import GoldCache

cache = GoldCache()  # one copy of the Gold pair in memory for every view

BASE_CSS = """
    .page-heading h2 { font-size: clamp(1.25rem, 2.2vw, 1.6rem); }
    .page-heading > .row { padding-block: .65rem !important; margin-bottom: .7rem !important; }
    .page-heading #gold-label { font-size: .875rem; }
"""


def page(title, subtitle, content):
    """Header with the Gold publication on screen, the store the views listen to, and the content."""
    pair = cache.get()
    return html.Main(dbc.Container([
        html.Header(theme.header(title, subtitle, pair), className="page-heading"),
        dcc.Store(id="gold-stamp", data=pair.stamp),
        content,
    ], fluid=True, className="px-3 px-lg-4"), className="bg-light min-vh-100")


def with_css(app, *styles):
    app.index_string = app.index_string.replace("</head>", "<style>" + BASE_CSS + "".join(styles) + "</style></head>")
    return app


@callback(
    Output("gold-stamp", "data"), Output("gold-label", "children"),
    Input("refresh", "n_clicks"), State("gold-stamp", "data"),
    prevent_initial_call=True,
)
def refresh(_clicks, shown_stamp):
    """Publish a newer Gold pair to the views; nothing changes when the one on screen is still the newest."""
    pair = cache.get()
    if pair.stamp == shown_stamp:
        raise PreventUpdate
    return pair.stamp, pair.label
