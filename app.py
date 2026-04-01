import streamlit as st
import snowflake.connector
import pandas as pd
import plotly.graph_objects as go

st.set_page_config(page_title="SMG KPIs", layout="wide", initial_sidebar_state="collapsed")

ALL_PROVIDERS = "All providers"

QUERY = """
WITH
-- State filter is injected here at query time — all downstream CTEs inherit the scope
provider_npis AS (
    SELECT DISTINCT PROVIDER_NPI
    FROM final.MART_PROVIDERS
    WHERE IS_PROVIDER_ADDRESS_CURRENT = TRUE
    /* STATE_FILTER */
),
awv_weekly AS (
    SELECT
        DOS_WEEK,
        YEAR(DOS_WEEK)                                  AS dos_year,
        SUB_IPA,
        HEALTHPLAN,
        PROVIDER_ID                                     AS provider_npi,
        PROVIDER_NAME,
        ELIGIBLE_MEMBERS,
        COMPLETED_MEMBERS,
        COMPLETION_RATE
    FROM final.MART_PROVIDERS_AWV_BY_WEEK
    WHERE PROVIDER_ID IN (SELECT PROVIDER_NPI FROM provider_npis)
      AND YEAR(DOS_WEEK) >= /* YEAR_FILTER */
),
member_provider AS (
    SELECT
        fa.MEMBER_MPI_NUMBER,
        fa.PROVIDER_NPI,
        fa.COMPANY_ID,
        fa.SUB_IPA,
        DATE_TRUNC('month', fa.MONTH_START)             AS attribution_month
    FROM final.FCT_MEMBERS_ATTRIBUTION fa
    WHERE fa.PROVIDER_NPI IN (SELECT PROVIDER_NPI FROM provider_npis)
      AND fa.PROVIDER_NPI IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY fa.MEMBER_MPI_NUMBER, DATE_TRUNC('month', fa.MONTH_START)
        ORDER BY fa.MONTH_START DESC
    ) = 1
),
hcc_weekly AS (
    SELECT
        h.DOS_WEEK,
        YEAR(h.DOS_WEEK)                                AS dos_year,
        mp.PROVIDER_NPI,
        COUNT(DISTINCT h.MEMBER_MPI_NUMBER)             AS members_with_hcc,
        ROUND(AVG(member_counts.distinct_hcc_count), 2) AS avg_hcc_per_member
    FROM final.MART_RAF_MEMBERS_HCCS_BY_WEEK h
    INNER JOIN member_provider mp
        ON h.MEMBER_MPI_NUMBER = mp.MEMBER_MPI_NUMBER
        AND DATE_TRUNC('month', h.DOS_WEEK) = mp.attribution_month
    INNER JOIN (
        SELECT MEMBER_MPI_NUMBER, DOS_WEEK,
               COUNT(DISTINCT HCC_CODE) AS distinct_hcc_count
        FROM final.MART_RAF_MEMBERS_HCCS_BY_WEEK
        WHERE HCC_CODE IS NOT NULL
        GROUP BY 1, 2
    ) member_counts
        ON h.MEMBER_MPI_NUMBER = member_counts.MEMBER_MPI_NUMBER
        AND h.DOS_WEEK = member_counts.DOS_WEEK
    GROUP BY 1, 2, 3
),
-- RAF model parameters per year (normalization, coding adjustment, model blend)
raf_models AS (
    SELECT DOS_YEAR, VERSION_TYPE, NORMALIZATION_FACTOR,
           MA_CODING_PATTERN_ADJUSTMENT_FACTOR, MODEL_BLEND
    FROM seeds.SEED_RAF_MODELS
    WHERE MODEL_TYPE = 'HCC' AND IS_ACTIVE = 1
),
-- First week each HCC was seen for each attributed member, per year
member_hcc_first_seen AS (
    SELECT h.MEMBER_MPI_NUMBER, YEAR(h.DOS_WEEK) AS dos_year,
           h.HCC_CODE, MIN(h.DOS_WEEK) AS first_seen_week
    FROM final.MART_RAF_MEMBERS_HCCS_BY_WEEK h
    WHERE h.HCC_CODE IS NOT NULL
      AND h.MEMBER_MPI_NUMBER IN (SELECT DISTINCT MEMBER_MPI_NUMBER FROM member_provider)
      AND YEAR(h.DOS_WEEK) >= /* YEAR_FILTER */
    GROUP BY 1, 2, 3
),
-- All (member, week) pairs in scope
member_weeks AS (
    SELECT DISTINCT MEMBER_MPI_NUMBER, DOS_WEEK, YEAR(DOS_WEEK) AS dos_year
    FROM final.MART_RAF_MEMBERS_HCCS_BY_WEEK
    WHERE MEMBER_MPI_NUMBER IN (SELECT DISTINCT MEMBER_MPI_NUMBER FROM member_provider)
      AND YEAR(DOS_WEEK) >= /* YEAR_FILTER */
),
-- For each (member, week), all HCCs captured up to that point in the same year
member_cumulative_hccs AS (
    SELECT mw.MEMBER_MPI_NUMBER, mw.DOS_WEEK, mw.dos_year, mf.HCC_CODE
    FROM member_weeks mw
    INNER JOIN member_hcc_first_seen mf
        ON mw.MEMBER_MPI_NUMBER = mf.MEMBER_MPI_NUMBER
        AND mw.dos_year = mf.dos_year
        AND mf.first_seen_week <= mw.DOS_WEEK
),
-- Apply V28 HCC hierarchy: remove HCCs that are trumped by a more severe HCC present that week
-- NOTE: assumes HCC_CODE is stored as an integer (e.g. 18); adjust cast if stored as 'HCC18'
member_hccs_v28 AS (
    SELECT mch.MEMBER_MPI_NUMBER, mch.DOS_WEEK, mch.dos_year, mch.HCC_CODE
    FROM member_cumulative_hccs mch
    LEFT JOIN (
        SELECT h.TRUMPED_HCC, keeper.MEMBER_MPI_NUMBER, keeper.DOS_WEEK
        FROM seeds.SEED_RAF_HCC_HIERARCHY h
        INNER JOIN member_cumulative_hccs keeper
            ON keeper.HCC_CODE = h.KEEP_HCC
           AND h.MODEL_VERSION = 'V28'
    ) trump
        ON mch.MEMBER_MPI_NUMBER = trump.MEMBER_MPI_NUMBER
       AND mch.DOS_WEEK = trump.DOS_WEEK
       AND mch.HCC_CODE = trump.TRUMPED_HCC
    WHERE trump.TRUMPED_HCC IS NULL
),
-- Apply V24 hierarchy (for blended years like 2024/2025)
member_hccs_v24 AS (
    SELECT mch.MEMBER_MPI_NUMBER, mch.DOS_WEEK, mch.dos_year, mch.HCC_CODE
    FROM member_cumulative_hccs mch
    LEFT JOIN (
        SELECT h.TRUMPED_HCC, keeper.MEMBER_MPI_NUMBER, keeper.DOS_WEEK
        FROM seeds.SEED_RAF_HCC_HIERARCHY h
        INNER JOIN member_cumulative_hccs keeper
            ON keeper.HCC_CODE = h.KEEP_HCC
           AND h.MODEL_VERSION = 'V24'
    ) trump
        ON mch.MEMBER_MPI_NUMBER = trump.MEMBER_MPI_NUMBER
       AND mch.DOS_WEEK = trump.DOS_WEEK
       AND mch.HCC_CODE = trump.TRUMPED_HCC
    WHERE trump.TRUMPED_HCC IS NULL
),
-- Sum HCC weights per member per week — V28
-- HCC_CODE is stored as 'HCC23'; FACTOR_CODE is 'CNA_HCC23'
-- Assumes CNA (Community Non-dual Aged) segment for all members
member_hcc_score_v28 AS (
    SELECT mh.MEMBER_MPI_NUMBER, mh.DOS_WEEK, mh.dos_year,
           SUM(f.RAF_SCORE_RAW)                         AS hcc_score
    FROM member_hccs_v28 mh
    INNER JOIN seeds.SEED_RAF_FACTORS f
        ON f.FACTOR_CODE = 'CNA_' || mh.HCC_CODE
       AND f.MODEL_VERSION = 'V28'
    GROUP BY 1, 2, 3
),
-- Sum HCC weights per member per week — V24
member_hcc_score_v24 AS (
    SELECT mh.MEMBER_MPI_NUMBER, mh.DOS_WEEK, mh.dos_year,
           SUM(f.RAF_SCORE_RAW)                         AS hcc_score
    FROM member_hccs_v24 mh
    INNER JOIN seeds.SEED_RAF_FACTORS f
        ON f.FACTOR_CODE = 'CNA_' || mh.HCC_CODE
       AND f.MODEL_VERSION = 'V24'
    GROUP BY 1, 2, 3
),
-- Year-end HCC scores (latest week per member per year) — used to extract demographic component
member_annual_hcc_v28 AS (
    SELECT MEMBER_MPI_NUMBER, dos_year, hcc_score
    FROM member_hcc_score_v28
    QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_MPI_NUMBER, dos_year ORDER BY DOS_WEEK DESC) = 1
),
member_annual_hcc_v24 AS (
    SELECT MEMBER_MPI_NUMBER, dos_year, hcc_score
    FROM member_hcc_score_v24
    QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_MPI_NUMBER, dos_year ORDER BY DOS_WEEK DESC) = 1
),
-- Isolate the demographic RAF component per member using the most recent finalized year.
-- RAF_MEMBER_SCORE only has prior year-end scores (current year isn't finalized yet).
-- We use the latest available year's RAF_FINAL to extract the demographic base,
-- then project it forward into the current-year weekly calculation.
-- Formula: demographic_raw = RAF_FINAL * norm / (1 - coding_adj) - blended_hcc_raw
member_demographic_raf AS (
    SELECT
        ms.MEMBER_MPI_NUMBER,
        ms.RAF_FINAL
            * COALESCE(rm28.NORMALIZATION_FACTOR, 1)
            / NULLIF(1 - COALESCE(rm28.MA_CODING_PATTERN_ADJUSTMENT_FACTOR, 0), 0)
        - COALESCE(h28.hcc_score, 0) * COALESCE(rm28.MODEL_BLEND, 1)
        - COALESCE(h24.hcc_score, 0) * COALESCE(rm24.MODEL_BLEND, 0)
                                                        AS demographic_raw
    FROM product.RAF_MEMBER_SCORE ms
    LEFT JOIN raf_models rm28
        ON ms.DOS_YEAR = rm28.DOS_YEAR AND rm28.VERSION_TYPE = 'V28'
    LEFT JOIN raf_models rm24
        ON ms.DOS_YEAR = rm24.DOS_YEAR AND rm24.VERSION_TYPE = 'V24'
    LEFT JOIN member_annual_hcc_v28 h28
        ON ms.MEMBER_MPI_NUMBER = h28.MEMBER_MPI_NUMBER AND ms.DOS_YEAR = h28.dos_year
    LEFT JOIN member_annual_hcc_v24 h24
        ON ms.MEMBER_MPI_NUMBER = h24.MEMBER_MPI_NUMBER AND ms.DOS_YEAR = h24.dos_year
    WHERE ms.MEMBER_MPI_NUMBER IN (SELECT DISTINCT MEMBER_MPI_NUMBER FROM member_provider)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY ms.MEMBER_MPI_NUMBER ORDER BY ms.DOS_YEAR DESC) = 1
),
-- Combine demographic base + cumulative weekly HCC score, then normalize
member_weekly_raf AS (
    SELECT
        s28.MEMBER_MPI_NUMBER,
        s28.DOS_WEEK,
        s28.dos_year,
        ROUND(
            (
                COALESCE(dem.demographic_raw, 0)
                + COALESCE(s28.hcc_score, 0) * COALESCE(rm28.MODEL_BLEND, 1)
                + COALESCE(s24.hcc_score, 0) * COALESCE(rm24.MODEL_BLEND, 0)
            )
            / NULLIF(rm28.NORMALIZATION_FACTOR, 0)
            * (1 - COALESCE(rm28.MA_CODING_PATTERN_ADJUSTMENT_FACTOR, 0))
        , 3)                                            AS raf_weekly
    FROM member_hcc_score_v28 s28
    LEFT JOIN member_hcc_score_v24 s24
        ON s28.MEMBER_MPI_NUMBER = s24.MEMBER_MPI_NUMBER AND s28.DOS_WEEK = s24.DOS_WEEK
    LEFT JOIN member_demographic_raf dem
        ON s28.MEMBER_MPI_NUMBER = dem.MEMBER_MPI_NUMBER
    LEFT JOIN raf_models rm28
        ON s28.dos_year = rm28.DOS_YEAR AND rm28.VERSION_TYPE = 'V28'
    LEFT JOIN raf_models rm24
        ON s28.dos_year = rm24.DOS_YEAR AND rm24.VERSION_TYPE = 'V24'
),
-- Average weekly RAF per provider per week
raf_weekly AS (
    SELECT
        mwr.DOS_WEEK,
        YEAR(mwr.DOS_WEEK)                              AS dos_year,
        mp.PROVIDER_NPI,
        COUNT(DISTINCT mwr.MEMBER_MPI_NUMBER)           AS raf_member_count,
        ROUND(AVG(mwr.raf_weekly), 3)                   AS avg_raf_weekly
    FROM member_weekly_raf mwr
    INNER JOIN member_provider mp
        ON mwr.MEMBER_MPI_NUMBER = mp.MEMBER_MPI_NUMBER
        AND DATE_TRUNC('month', mwr.DOS_WEEK) = mp.attribution_month
    GROUP BY 1, 2, 3
),
-- Recapture denominator: opportunity HCCs per member per year from the annual mart.
-- ARRAY_HCCS_PAST_5_YRS = prior 5 years of HCCs — stable once the year is finalized.
member_recapture_opp AS (
    SELECT
        mh.MEMBER_MPI_NUMBER,
        mh.DOS_YEAR,
        f.value::STRING                                 AS opp_hcc_code
    FROM final.MART_RAF_MEMBERS_HCCS mh,
    LATERAL FLATTEN(input => mh.ARRAY_HCCS_PAST_5_YRS) f
    WHERE mh.DOS_YEAR >= /* YEAR_FILTER */
      AND mh.MEMBER_MPI_NUMBER IN (SELECT DISTINCT MEMBER_MPI_NUMBER FROM member_provider)
),
member_recapture_denom AS (
    SELECT MEMBER_MPI_NUMBER, DOS_YEAR, COUNT(DISTINCT opp_hcc_code) AS total_opportunity
    FROM member_recapture_opp
    GROUP BY 1, 2
),
-- For each (member, week): count opportunity HCCs captured YTD
member_ytd_recapture AS (
    SELECT
        mcc.MEMBER_MPI_NUMBER,
        mcc.DOS_WEEK,
        mcc.dos_year,
        COUNT(DISTINCT ro.opp_hcc_code)                AS ytd_recaptured,
        d.total_opportunity
    FROM member_cumulative_hccs mcc
    LEFT JOIN member_recapture_opp ro
        ON mcc.MEMBER_MPI_NUMBER = ro.MEMBER_MPI_NUMBER
       AND mcc.dos_year = ro.DOS_YEAR
       AND mcc.HCC_CODE = ro.opp_hcc_code
    LEFT JOIN member_recapture_denom d
        ON mcc.MEMBER_MPI_NUMBER = d.MEMBER_MPI_NUMBER
       AND mcc.dos_year = d.DOS_YEAR
    GROUP BY 1, 2, 3, d.total_opportunity
),
-- Aggregate to provider+week level
raf_recapture_ytd AS (
    SELECT
        myr.DOS_WEEK,
        myr.dos_year,
        mp.PROVIDER_NPI,
        ROUND(AVG(
            CASE WHEN myr.total_opportunity > 0
                 THEN myr.ytd_recaptured::FLOAT / myr.total_opportunity
                 ELSE NULL END
        ), 3)                                          AS avg_recapture_rate
    FROM member_ytd_recapture myr
    INNER JOIN member_provider mp
        ON myr.MEMBER_MPI_NUMBER = mp.MEMBER_MPI_NUMBER
       AND DATE_TRUNC('month', myr.DOS_WEEK) = mp.attribution_month
    GROUP BY 1, 2, 3
)
SELECT
    a.DOS_WEEK,
    a.dos_year,
    a.HEALTHPLAN,
    a.SUB_IPA,
    a.provider_npi,
    a.PROVIDER_NAME,
    p.PROVIDER_ADDRESS_STATE                            AS provider_state,
    a.ELIGIBLE_MEMBERS,
    a.COMPLETED_MEMBERS,
    ROUND(a.COMPLETION_RATE * 100, 1)                   AS awv_pct,
    h.members_with_hcc,
    h.avg_hcc_per_member,
    rw.avg_raf_weekly                                   AS avg_raf_final,
    ryt.avg_recapture_rate                                 AS avg_recapture_rate,
    rw.raf_member_count
FROM awv_weekly a
INNER JOIN final.MART_PROVIDERS p
    ON a.provider_npi = p.PROVIDER_NPI
    AND p.IS_PROVIDER_ADDRESS_CURRENT = TRUE  -- for display columns only; scope already set by provider_npis
LEFT JOIN hcc_weekly h
    ON a.DOS_WEEK = h.DOS_WEEK
    AND a.provider_npi = h.PROVIDER_NPI
LEFT JOIN raf_weekly rw
    ON a.DOS_WEEK = rw.DOS_WEEK
    AND a.provider_npi = rw.PROVIDER_NPI
LEFT JOIN raf_recapture_ytd ryt
    ON a.DOS_WEEK = ryt.DOS_WEEK
    AND a.provider_npi = ryt.PROVIDER_NPI
ORDER BY
    a.provider_npi, a.DOS_WEEK
"""

def get_conn():
    # Prod: set [snowflake] in .streamlit/secrets.toml with password field.
    # Dev fallback: externalbrowser (interactive browser popup, local only).
    try:
        sf = st.secrets["snowflake"]
        kwargs = dict(account=sf["account"], user=sf["user"],
                      role=sf["role"], database=sf["database"])
        if "password" in sf:
            kwargs["password"] = sf["password"]
        else:
            kwargs["authenticator"] = "externalbrowser"
    except Exception:
        kwargs = dict(
            account="CAREABOUTHEALTH-SNF_USEAST_01",
            user="CONSULTANT.EVANGELINE@CAREABOUT.COM",
            authenticator="externalbrowser",
            role="FR - AMM DEVELOPER",
            database="qa_amm_smg",
        )
    return snowflake.connector.connect(**kwargs)

@st.cache_data(ttl=21600)
def load_data(states: tuple, cutoff_year: int):
    state_list = ", ".join(f"'{s}'" for s in states)
    query = (
        QUERY
        .replace("/* STATE_FILTER */", f"AND PROVIDER_ADDRESS_STATE IN ({state_list})")
        .replace("/* YEAR_FILTER */", str(cutoff_year))
    )
    conn = get_conn()
    df = pd.read_sql(query, conn)
    conn.close()
    df.columns = [c.lower() for c in df.columns]
    df["dos_week"] = pd.to_datetime(df["dos_week"])
    df["provider_name"] = df["provider_name"].str.replace(r",(?!\s)", ", ", regex=True)
    return df


# ── Session state init ───────────────────────────────────────────────────────
for key, default in [("selected_states", []), ("selected_payers", [])]:
    if key not in st.session_state:
        st.session_state[key] = default


# ── Header ──────────────────────────────────────────────────────────────────
st.markdown("""
<style>
/* Keep metric columns side-by-side on mobile */
div[data-testid="stHorizontalBlock"] {
    flex-wrap: nowrap !important;
}
/* Provider selectbox — large tap target, prominent */
div[data-testid="stSelectbox"] > div > div {
    font-size: 1.05rem !important;
    font-weight: 600 !important;
    min-height: 2.75rem !important;
}
/* Shrink metric label + value font for narrow screens */
div[data-testid="stMetric"] label {
    font-size: 0.72rem !important;
}
div[data-testid="stMetricValue"] {
    font-size: 1rem !important;
}
div[data-testid="stMetricDelta"] {
    font-size: 0.7rem !important;
}
</style>
""", unsafe_allow_html=True)
st.markdown("**SMG — Weekly KPIs**")

# ── Sidebar Filters ──────────────────────────────────────────────────────────
st.sidebar.header("Filters")

available_states = ["HI", "WA"]

selected_states = st.sidebar.multiselect(
    "State",
    options=available_states,
    key="selected_states",
    placeholder="All states",
)

# If nothing selected, load all states; otherwise load only selected
states_to_load = tuple(selected_states) if selected_states else tuple(available_states)

try:
    with st.spinner("Loading data from Snowflake..."):
        df = load_data(states_to_load, pd.Timestamp.now().year - 1)
except Exception as e:
    st.error(f"Could not connect to Snowflake: {e}")
    st.stop()

selected_payers = st.sidebar.multiselect(
    "Payer",
    options=sorted(df["healthplan"].dropna().unique().tolist()),
    key="selected_payers",
    placeholder="All payers",
)

_col_clear, _col_refresh = st.sidebar.columns(2)
if _col_clear.button("Clear", use_container_width=True):
    st.session_state.selected_states = []
    st.session_state.selected_payers = []
    st.session_state.selected_provider = ALL_PROVIDERS
    if "provider" in st.query_params:
        del st.query_params["provider"]
    st.rerun()
if _col_refresh.button("Refresh", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

# ── Provider Selector (main content) ─────────────────────────────────────────
_only_2026 = st.sidebar.checkbox("2026 data only", value=False)

_provider_names = sorted(df["provider_name"].dropna().unique().tolist())
if _only_2026:
    _df26 = df[df["dos_year"] == 2026]
    _has_awv  = set(_df26[_df26["awv_pct"] > 0]["provider_name"].dropna().unique())
    _has_hcc  = set(_df26[_df26["avg_hcc_per_member"].notna()]["provider_name"].dropna().unique())
    _providers_with_2026 = _has_awv & _has_hcc
    _provider_names = [p for p in _provider_names if p in _providers_with_2026]
_provider_options = [ALL_PROVIDERS] + _provider_names

# Pre-select from URL on first load (enables bookmarking a specific provider)
if "selected_provider" not in st.session_state:
    _url_provider = st.query_params.get("provider", ALL_PROVIDERS)
    st.session_state["selected_provider"] = (
        _url_provider if _url_provider in _provider_options else ALL_PROVIDERS
    )

# If the current selection was filtered out, reset to All
if st.session_state.get("selected_provider") not in _provider_options:
    st.session_state["selected_provider"] = ALL_PROVIDERS

selected_provider = st.selectbox(
    "Provider",
    options=_provider_options,
    key="selected_provider",
    label_visibility="collapsed",
)

# Keep URL in sync so the current provider can be bookmarked
if selected_provider != ALL_PROVIDERS:
    if st.query_params.get("provider") != selected_provider:
        st.query_params["provider"] = selected_provider
elif "provider" in st.query_params:
    del st.query_params["provider"]

# ── Apply Filters ────────────────────────────────────────────────────────────
def apply_filters(data):
    if selected_payers:
        data = data[data["healthplan"].isin(selected_payers)]
    if selected_provider != ALL_PROVIDERS:
        data = data[data["provider_name"] == selected_provider]
    return data

filtered_all = apply_filters(df)

if filtered_all.empty:
    st.info("No data for the selected filters.")
    st.stop()

if selected_provider != ALL_PROVIDERS:
    st.markdown(f"### {selected_provider}")

def _agg_weeks(data):
    raw = data.groupby("dos_week").agg(
        eligible_members=("eligible_members", "sum"),
        completed_members=("completed_members", "sum"),
        avg_hcc_per_member=("avg_hcc_per_member", "mean"),
        avg_raf_final=("avg_raf_final", "mean"),
        avg_recapture_rate=("avg_recapture_rate", "mean"),
    )
    raw["awv_pct"] = (
        raw["completed_members"] / raw["eligible_members"].replace(0, float("nan")) * 100
    ).round(3)
    return raw


latest_week = filtered_all["dos_week"].max()
as_of_str = latest_week.strftime("%b %d, %Y") if pd.notna(latest_week) else "N/A"
st.caption(f"As of {as_of_str}")

st.caption("Last 4 Weeks")

recent_weeks = sorted(filtered_all["dos_week"].dropna().unique())[-4:]
latest       = recent_weeks[-1]
py_week      = latest - pd.Timedelta(days=364)
older_weeks  = sorted(recent_weeks[:-1], reverse=True)

_history_raw = _agg_weeks(filtered_all[filtered_all["dos_week"].isin(recent_weeks)])
_prior_raw   = _agg_weeks(filtered_all[filtered_all["dos_week"] == py_week])

metrics_config = [
    ("awv_pct",            "AWV %",             lambda v: f"{v:.1f}%"),
    ("avg_hcc_per_member", "Avg HCCs/Patient",  lambda v: f"{v:.2f}"),
    ("avg_raf_final",      "Avg RAF Score",      lambda v: f"{v:.3f}"),
    ("avg_recapture_rate", "Avg Recapture Rate", lambda v: f"{v:.1%}"),
]

row_data = []
for col_key, label, fmt_val in metrics_config:
    cy_val  = _history_raw.loc[latest,   col_key] if latest   in _history_raw.index else None
    py_val  = _prior_raw.loc[py_week,    col_key] if py_week  in _prior_raw.index   else None
    row = [
        fmt_val(cy_val) if cy_val is not None and not pd.isna(cy_val) else "—",
        fmt_val(py_val) if py_val is not None and not pd.isna(py_val) else "—",
    ]
    for week in older_weeks:
        val = _history_raw.loc[week, col_key] if week in _history_raw.index else None
        row.append(fmt_val(val) if val is not None and not pd.isna(val) else "—")
    row_data.append(row)

latest_label = latest.strftime("%b %d")
col_labels   = [latest_label, "Prior Year"] + [d.strftime("%b %d") for d in older_weeks]
row_labels   = [label for _, label, _ in metrics_config]
weeks_df     = pd.DataFrame(row_data, index=row_labels, columns=col_labels)

def _style_table(df):
    styles = pd.DataFrame("", index=df.index, columns=df.columns)
    styles[latest_label] = "font-weight: bold; background-color: #e8f4ea"
    styles["Prior Year"] = "color: #999; font-style: italic"
    return styles

st.dataframe(weeks_df.style.apply(_style_table, axis=None))

st.caption("Trends")

weekly = _agg_weeks(filtered_all).reset_index()

prior = weekly.set_index("dos_week")
prior.index = prior.index + pd.DateOffset(days=364)
weekly = weekly.merge(
    prior[["awv_pct", "avg_hcc_per_member", "avg_raf_final", "avg_recapture_rate"]]
    .rename(columns=lambda c: c + "_py"),
    left_on="dos_week", right_index=True, how="left"
)

_vline_dates = []
if not weekly.empty:
    _min_date, _max_date = weekly["dos_week"].min(), weekly["dos_week"].max()
    _vline_dates = [
        pd.Timestamp(yr, 1, 1)
        for yr in range(_min_date.year, _max_date.year + 1)
        if _min_date < pd.Timestamp(yr, 1, 1) < _max_date
    ]

def add_vlines(fig):
    for jan1 in _vline_dates:
        fig.add_vline(
            x=jan1.timestamp() * 1000,
            line_dash="dash", line_color="gray",
            annotation_text=str(jan1.year), annotation_position="top",
            annotation_font_size=10,
        )

def line_chart(data, x, y, title, y_label):
    y_py = y + "_py"
    fig = go.Figure()
    if y_py in data.columns:
        fig.add_trace(go.Scatter(
            x=data[x], y=data[y_py],
            name="Prior Year", line=dict(color="lightblue", dash="dot"),
            hovertemplate="Prior year: %{y}<extra></extra>",
        ))
    fig.add_trace(go.Scatter(
        x=data[x], y=data[y],
        name="Current", line=dict(color="#1f77b4"),
        hovertemplate="%{y}<extra></extra>",
    ))
    add_vlines(fig)
    fig.update_layout(
        title=dict(text=title, font=dict(size=13)),
        xaxis=dict(type="date", fixedrange=True),
        yaxis=dict(title=y_label, fixedrange=True),
        legend=dict(orientation="h", y=-0.25, font=dict(size=11)),
        margin=dict(t=35, b=0, l=0, r=0),
        height=200,
        hovermode="x unified",
        dragmode=False,
    )
    st.plotly_chart(fig, config={"displayModeBar": False})

line_chart(weekly, "dos_week", "awv_pct", "AWV %", "AWV %")
line_chart(weekly, "dos_week", "avg_hcc_per_member", "Avg HCCs/Patient", "HCCs/Patient")
line_chart(weekly, "dos_week", "avg_raf_final", "Avg RAF Score", "RAF Score")
line_chart(weekly, "dos_week", "avg_recapture_rate", "Avg Recapture Rate", "Recapture Rate")
