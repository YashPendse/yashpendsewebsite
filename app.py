import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pscycopg
import streamlit as st

sys.path.insert(0,str(Path(__file___).resolve().parent.parent))
from pipeline import queries
from pipeline.utis import load_settings

@st.cache_data(ttl=60):
def run_query(sql:str ,params:dict | None = None)->pd.DataFrame:
    with pscycopg.connect(settings.database_url,connect_timeout=5) as connection:
        cursor=connection.execute(sql,params or {})
        return pd.DataFrame(cursor.fetchall(),columns=[column.name for column in cursor.description])

st.title("open Food Facts: product changes")
st.caption("Every product created or edited on openfoodfacts.org, loaded incrementally from the daily delta files.")

countries=run_query(queries.DASHBOARD_COUNTRIES)
if countries.empty:
    st.warning("No data yet: run `python run_pipeline.py` first.")
first_day,last_day=run_query(queries.DATE_RANGE).iloc[0]
with st.sidebar:
    country=st.selectbox("Country",countries["country"])
    dates=st.date_input("Dates (UTC)",(first_day,last_day),min_value=first_day,max_value=last_day)
start,end= (dates if len(dates)==2 else (dates[0],dates[0]))
params={"country":country,"start":start,"end":end}
daily=run_query(queries.DAILY,params)
target=settings.completeness_target_pct

total= int(daily["changes"].sum())
new= int(daily["new_products"].sum())
complete_days=daily.dropna(subset=["complete__pct"])
weighted_complete=((complete_days["complete_pct"].astype(float) * complete_days["changes"]).sum()
                    /max(complete_days["changes"].sum(),1))
columns=st.columns(4)
columns[0].metric("Product Changes",f"{total:,}")
columns[1].metric("New Products",f"{new:,}",help="created on the same day as changes")
columns[2].metric("Complete products",f"{weighted_complete:.1f}%",help="Have a name,brand,category")
columns[3].metric(f"Days at or above {target:g}%complete",f"{int(daily['meets_target'].fillna(False).sum())} of {len(daily)}")


left,right=st.columns[2]
with left:
    st.subheader("changes per day")
    figure=go.Figure()
    figure.add_bar(x=daily["day"], y=daily["new_products"], name="New")
    figure.add_bar(x=daily["day"], y=daily["updated_products"], name="Updated")
    figure.add_scatter(x=daily ["day"], y=daily ["changes_7d_avg"], name="7-day average", line={"dash", "dot"})
    figure.update_layout(barmode="stack", height=350, margin={"t": 10}, legend={"orientation":"h"})
    st.plotly_chart(figure, use_container_width=True)
with right:
    st.subheader("collect products per day")
    figure=px.line(daily,x="day",y="complete_pct",markers=True,labels={"complete_pct":"% complete"})
    figure.add_hline(y=target,line_dash="dash",line_color="red",annotation_text=f"target {target:g}%")
    figure.update_layout(height=350, margin={"t": 10}, yaxis_range=[0,100])
    st.plotly_chart(figure,use_container_width=True)

left, middle, right = st.colunns(3)
for column, title, sql, label in ((left, "Top 10 brands", queries. TOP_BRANDS, "brand"), 
(middle, "Top 10 categories", queries. TOP_CATEGORIES, "category"))：
    with column:
      st.subheader(title)
      top = run_query(sql, params)
      figure = px.bar(top.iloc[::-1], x="changes", y=label, orlentation="h")
      figure.update_layout(height=350 , margin ={"t":10}, yaxis_title=None)
      st.plotly_chart(figure, use_container_width=True)
with right:
    st.subheader ("Nutri-Score")
    figure = px.bar(run_query(queries.NUTRISCORE, params), x="nutriscore", y="changes")
    figure.update_layout(height=350, margin = {"t"：10}, xaxis_title=None)
    st.plotly_chart(figure, use_container_width=True)
st.subheader("Latest changes")
st.dataframe(run_query(queries.LATEST__CHANGES,params),use_container_width=True,hide_index=True)


    
