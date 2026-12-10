import json, os
import duckdb
import matplotlib.pyplot as plt
import pandas as pd
import streamlit as st
from mplsoccer import Pitch
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

st.set_page_config(page_title="Football Analytics · Lakehouse", layout="wide")
st.title("⚽ Plateforme Data Football — Temps Réel & Après-Match")

DB_PATH = "dbt_foot/foot.duckdb"
LIVE_JSON = "data/live/live_state.json"

@st.cache_data(ttl=15)
def query_duckdb(sql: str) -> pd.DataFrame:
    con = duckdb.connect(DB_PATH, read_only=True)
    df = con.execute(sql).df()
    con.close()
    return df

players_df = query_duckdb("SELECT * FROM dim_players ORDER BY player_id")

tab1, tab2, tab3 = st.tabs([
    "🔴 Match en direct (Kafka + mplsoccer)",
    "📊 Analyse d'après-match (Heatmap & Tirs)",
    "🤖 Comparaison 2 matchs & Clustering (ML)",
])

# --- TAB 1 : LIVE ---
with tab1:
    col_ctrl1, col_ctrl2 = st.columns([1, 4])
    with col_ctrl1:
        if st.button("🔄 Rafraîchir le direct"):
            st.rerun()
        auto_refresh = st.checkbox("Auto-refresh (2s)", value=False)

    if os.path.exists(LIVE_JSON):
        with open(LIVE_JSON) as f:
            state = json.load(f)
        sec = int(state.get("second_ts", 0))
        mm, ss = divmod(sec, 60)
        sc = state.get("score", {"HOME": 0, "AWAY": 0})

        m1, m2, m3 = st.columns(3)
        m1.metric("Chrono match", f"{mm:02d}:{ss:02d}")
        m2.metric("Atlas FC (HOME)", sc.get("HOME", 0))
        m3.metric("Rif United (AWAY)", sc.get("AWAY", 0))

        pos_df = pd.DataFrame(state.get("positions", []))
        if not pos_df.empty:
            pos_df = pos_df.merge(players_df, on="player_id", how="left")
            pitch = Pitch(pitch_type="custom", pitch_length=105, pitch_width=68,
                          pitch_color="#1b5e20", line_color="white")
            fig, ax = pitch.draw(figsize=(10, 6.2))
            for team, color in [("HOME", "#e53935"), ("AWAY", "#1e88e5")]:
                sub = pos_df[pos_df["team_id"] == team]
                pitch.scatter(sub["x"], sub["y"], s=260, c=color, edgecolors="white", linewidth=1.5, ax=ax, label=team)
                for _, r in sub.iterrows():
                    ax.text(r["x"], r["y"], str(int(r["jersey_num"])), color="white",
                            ha="center", va="center", fontsize=8, fontweight="bold")
            ax.legend(loc="upper center", ncol=2, frameon=True)
            st.pyplot(fig, clear_figure=True)

        st.subheader("Derniers événements en direct (Kafka)")
        ev_df = pd.DataFrame(state.get("recent_events", []))
        if not ev_df.empty:
            st.dataframe(ev_df[["second_ts", "team_id", "event_type", "outcome", "xg"]].iloc[::-1], use_container_width=True)
    else:
        st.info("Aucun flux en direct détecté. Lancez `python src/consumer_foot.py` et `python src/producer_foot.py --speed 30`.")

    if auto_refresh:
        import time
        time.sleep(2)
        st.rerun()

# --- TAB 2 : POST-MATCH ---
with tab2:
    matches = query_duckdb("SELECT match_id FROM dim_matches ORDER BY match_id")["match_id"].tolist()
    c1, c2 = st.columns(2)
    sel_match = c1.selectbox("Match", matches, index=0)
    sel_player_name = c2.selectbox("Joueur (Heatmap)", players_df["player_name"].tolist(), index=9)
    sel_pid = int(players_df.loc[players_df["player_name"] == sel_player_name, "player_id"].iloc[0])

    team_stats = query_duckdb(f"SELECT * FROM mart_team_stats WHERE match_id = '{sel_match}' ORDER BY team_id")
    st.subheader("Statistiques équipes (couche Gold)")
    st.dataframe(team_stats, use_container_width=True)

    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader(f"Heatmap : {sel_player_name}")
        tr_p = query_duckdb(f"SELECT x, y FROM fct_tracking WHERE match_id = '{sel_match}' AND player_id = {sel_pid}")
        pitch = Pitch(pitch_type="custom", pitch_length=105, pitch_width=68,
                      pitch_color="#0e1117", line_color="#c7d5cc")
        fig_hm, ax_hm = pitch.draw(figsize=(8, 5.2))
        pitch.kdeplot(tr_p["x"], tr_p["y"], ax=ax_hm, fill=True, levels=60, thresh=0.05, cmap="hot", alpha=0.75)
        st.pyplot(fig_hm, clear_figure=True)

    with col_right:
        st.subheader("Carte des tirs (Atlas FC vs Rif United)")
        shots = query_duckdb(f"SELECT team_id, outcome, x, y, xg FROM fct_events WHERE match_id = '{sel_match}' AND event_type = 'shot'")
        pitch_s = Pitch(pitch_type="custom", pitch_length=105, pitch_width=68,
                        pitch_color="#1b5e20", line_color="white")
        fig_sh, ax_sh = pitch_s.draw(figsize=(8, 5.2))
        for team, color in [("HOME", "#ff5252"), ("AWAY", "#40c4ff")]:
            sub = shots[shots["team_id"] == team]
            goals = sub[sub["outcome"] == "goal"]
            other = sub[sub["outcome"] != "goal"]
            pitch_s.scatter(other["x"], other["y"], s=other["xg"] * 500 + 40, c=color, alpha=0.65,
                            edgecolors="white", ax=ax_sh, label=f"{team} tir")
            pitch_s.scatter(goals["x"], goals["y"], s=goals["xg"] * 600 + 120, c="gold", marker="*",
                            edgecolors="black", ax=ax_sh, label=f"{team} BUT")
        ax_sh.legend(loc="upper center", ncol=4, fontsize=8)
        st.pyplot(fig_sh, clear_figure=True)

    st.subheader("Statistiques individuelles (Gold)")
    p_stats = query_duckdb(f"SELECT * FROM mart_player_stats WHERE match_id = '{sel_match}' ORDER BY distance_km DESC")
    st.dataframe(p_stats, use_container_width=True)

# --- TAB 3 : COMPARISON & ML CLUSTERING ---
with tab3:
    st.subheader("Comparaison des deux matchs simulés (FOO-09)")
    all_teams = query_duckdb("SELECT * FROM mart_team_stats ORDER BY match_id, team_id")
    st.dataframe(all_teams, use_container_width=True)

    st.subheader("Clustering des profils de déplacement (K-Means, k=4)")
    p_all = query_duckdb("SELECT * FROM mart_player_stats")
    features = p_all[["distance_km", "nb_sprints", "max_speed_kmh", "avg_x"]].fillna(0)
    X = StandardScaler().fit_transform(features)
    p_all["cluster"] = KMeans(n_clusters=4, random_state=42, n_init=10).fit_predict(X)

    fig_cl, ax_cl = plt.subplots(figsize=(9, 4.5))
    for cl, grp in p_all.groupby("cluster"):
        ax_cl.scatter(grp["distance_km"], grp["nb_sprints"], label=f"Profil {cl}", s=70, alpha=0.8)
    ax_cl.set_xlabel("Distance parcourue (km)")
    ax_cl.set_ylabel("Nombre de sprints (>25 km/h)")
    ax_cl.set_title("Profils physiques découverts par K-Means")
    ax_cl.legend()
    ax_cl.grid(True, alpha=0.3)
    st.pyplot(fig_cl, clear_figure=True)
    st.dataframe(p_all[["match_id", "player_name", "role", "distance_km", "nb_sprints", "max_speed_kmh", "cluster"]].head(22), use_container_width=True)
