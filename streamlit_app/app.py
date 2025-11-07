import streamlit as st
import pandas as pd
from pymongo import MongoClient
import plotly.express as px
import plotly.graph_objects as go

# -------------------------------
# 🎨 Configuration générale
# -------------------------------
st.set_page_config(
    page_title="Job Analytics Dashboard",
    page_icon="💼",
    layout="wide"
)

# -------------------------------
# ⚙️ Connexion MongoDB
# -------------------------------
@st.cache_resource
def init_connection():
    client = MongoClient("mongodb://root:rootpassword@mongodb:27017/")
    return client

client = init_connection()
db = client["job_offers"]
collection = db["processed"]

# -------------------------------
# 📦 Chargement des données
# -------------------------------
data = list(collection.find())
if not data:
    st.warning("⚠️ Aucune donnée disponible.")
    st.stop()

df = pd.DataFrame(data)
df.fillna("N/A", inplace=True)

# Normalisation des noms de colonnes
df['job_category'] = df.get('title')
df['company_clean'] = df.get('company')
df['salary_min'] = df.get('predicted_salary', df.get('salary'))
df['location_clean'] = df.get('location')

# Nettoyage des valeurs numériques
df['salary_min'] = pd.to_numeric(df['salary_min'], errors='coerce')

# -------------------------------
# 🎯 KPIs (cartes principales)
# -------------------------------
total_offres = len(df)
top_categorie = df['job_category'].mode()[0] if len(df['job_category'].unique()) > 0 else "N/A"
salaire_moyen = round(df['salary_min'].mean(), 2) if df['salary_min'].notna().any() else "N/A"
sentiment_moyen = round(df['sentiment_score'].mean(), 2) if 'sentiment_score' in df else "N/A"

# Style personnalisé
st.markdown("""
    <style>
    .big-metric {
        background: linear-gradient(90deg, #1E3C72, #2A5298);
        padding: 20px;
        border-radius: 15px;
        color: white;
        text-align: center;
        font-size: 22px;
        box-shadow: 2px 2px 12px rgba(0,0,0,0.2);
    }
    </style>
""", unsafe_allow_html=True)

col1, col2, col3, col4 = st.columns(4)
col1.markdown(f"<div class='big-metric'>📊<br>Total Offres<br><b>{total_offres}</b></div>", unsafe_allow_html=True)
col2.markdown(f"<div class='big-metric'>🏆<br>Top Catégorie<br><b>{top_categorie}</b></div>", unsafe_allow_html=True)
col3.markdown(f"<div class='big-metric'>💰<br>Salaire Moyen<br><b>{salaire_moyen if salaire_moyen!='N/A' else '—'}</b></div>", unsafe_allow_html=True)
col4.markdown(f"<div class='big-metric'>🧠<br>Sentiment Moyen<br><b>{sentiment_moyen}</b></div>", unsafe_allow_html=True)

st.markdown("---")

# -------------------------------
# 🧭 Barre latérale
# -------------------------------
st.sidebar.title("📂 Navigation")
page = st.sidebar.radio(
    "Choisissez une section",
    ["📈 Statistiques", "🗺️ Répartition Géographique", "💼 Liste des Offres", "🔍 Recherche"]
)

# -------------------------------
# 📈 Statistiques globales
# -------------------------------
if page == "📈 Statistiques":
    st.subheader("📊 Distribution des offres par entreprise et par catégorie")

    # Top entreprises
    top_companies = df['company_clean'].value_counts().head(10)
    if not top_companies.empty:
        fig1 = px.bar(
            x=top_companies.values,
            y=top_companies.index,
            orientation='h',
            color=top_companies.values,
            color_continuous_scale='Blues',
            title="🏢 Top 10 entreprises qui recrutent"
        )
        fig1.update_layout(yaxis={'categoryorder': 'total ascending'})
        st.plotly_chart(fig1, use_container_width=True)

    # Distribution par catégorie
    if 'job_category' in df.columns:
        fig2 = px.pie(
            df,
            names='job_category',
            title="🧩 Répartition des offres par catégorie",
            color_discrete_sequence=px.colors.sequential.RdBu
        )
        st.plotly_chart(fig2, use_container_width=True)

    # Distribution des salaires
    if df['salary_min'].notna().any():
        st.subheader("💵 Distribution des salaires")
        fig3 = px.histogram(
            df,
            x='salary_min',
            nbins=20,
            title="Distribution des salaires",
            color_discrete_sequence=['#00CC96']
        )
        st.plotly_chart(fig3, use_container_width=True)

# -------------------------------
# 🗺️ Répartition géographique
# -------------------------------
elif page == "🗺️ Répartition Géographique":
    st.subheader("🗺️ Répartition des offres par localisation")

    location_counts = df['location_clean'].value_counts().head(15)
    if not location_counts.empty:
        fig = px.bar(
            x=location_counts.index,
            y=location_counts.values,
            labels={'x': 'Ville', 'y': 'Nombre d\'offres'},
            color=location_counts.values,
            color_continuous_scale='Turbo'
        )
        fig.update_layout(xaxis_tickangle=-45)
        st.plotly_chart(fig, use_container_width=True)

# -------------------------------
# 💼 Liste des offres
# -------------------------------
elif page == "💼 Liste des Offres":
    st.subheader("💼 Dernières Offres")

    for _, row in df.head(15).iterrows():
        st.markdown(f"""
        <div style="background:#F0F4FF;padding:15px;border-radius:10px;margin-bottom:10px;">
            <h4>💼 {row.get('title', 'N/A')}</h4>
            <b>🏢 Entreprise :</b> {row.get('company_clean', 'N/A')}<br>
            <b>📍 Localisation :</b> {row.get('location_clean', 'N/A')}<br>
            <b>💰 Salaire :</b> {row.get('salary_min', 'Non spécifié')}<br>
            <b>🧠 Sentiment :</b> {row.get('sentiment_score', 'N/A')}<br><br>
            <i>{row.get('description', '')[:250]}...</i>
        </div>
        """, unsafe_allow_html=True)

# -------------------------------
# 🔍 Recherche
# -------------------------------
elif page == "🔍 Recherche":
    st.subheader("🔍 Recherche d’offres")

    query = st.text_input("Entrez un mot-clé (titre, entreprise, lieu...)")
    if query:
        results = df[df.apply(lambda row: query.lower() in str(row).lower(), axis=1)]
        st.success(f"{len(results)} offres trouvées pour '{query}'")
    else:
        results = df

    for _, row in results.head(10).iterrows():
        st.markdown(f"""
        <div style="background:#E6FFFA;padding:15px;border-radius:10px;margin-bottom:10px;">
            <b>💼 {row.get('title', 'N/A')}</b> — {row.get('company_clean', 'N/A')}<br>
            📍 {row.get('location_clean', 'N/A')} | 💰 {row.get('salary_min', 'Non spécifié')}<br>
            <small>{row.get('description', '')[:200]}...</small>
        </div>
        """, unsafe_allow_html=True)

# -------------------------------
# 📎 Footer
# -------------------------------
st.markdown("---")
st.markdown(
    "<center>© 2025 <b>Elhassan Daguagui</b> | Projet Big Data & Analytics 💡</center>",
    unsafe_allow_html=True
)
