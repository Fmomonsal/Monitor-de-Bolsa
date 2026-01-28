import streamlit as st
import pandas as pd
import time
import os
import ingesta
import procesamiento
import requests
import ssl
import certifi

st.set_page_config(page_title="Monitor de Bolsa", layout="wide")

ARCHIVO_CONFIG = "tickers.csv"

def cargar_tickers():
    if os.path.exists(ARCHIVO_CONFIG):
        df = pd.read_csv(ARCHIVO_CONFIG)
        return df['symbol'].tolist()
    else:
        return ["AAPL", "TSLA"]

def guardar_nuevo_ticker(nuevo_ticker):
    tickers_actuales = cargar_tickers()
    if nuevo_ticker not in tickers_actuales:
        tickers_actuales.append(nuevo_ticker)
        df = pd.DataFrame(tickers_actuales, columns=['symbol'])
        df.to_csv(ARCHIVO_CONFIG, index=False)
        return True
    return False

# --- SCRAPING DE WIKIPEDIA ---
def importar_sp500():
    """Descarga S&P 500 usando requests para evitar bloqueos de seguridad"""
    url = 'https://en.wikipedia.org/wiki/List_of_S%26P_500_companies'
    
    try:
        # 1. Configuración para evitar bloqueo de Wikipedia (User-Agent)
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.114 Safari/537.36"
        }
        
        # 2. Configuración para evitar error de certificados SSL en Mac
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        
        # 3. Hacemos la petición manual
        response = requests.get(url, headers=headers, verify=certifi.where())
        
        # 4. Leemos el HTML con Pandas
        # Usamos .text de la respuesta para que pandas lo lea
        tablas = pd.read_html(response.text)
        df_sp500 = tablas[0]
        
        nuevos_tickers = df_sp500['Symbol'].tolist()
        
        actuales = cargar_tickers()
        combinados = list(set(actuales + nuevos_tickers))
        
        df_final = pd.DataFrame(combinados, columns=['symbol'])
        df_final.to_csv(ARCHIVO_CONFIG, index=False)
        return len(nuevos_tickers)
        
    except Exception as e:
        print(f"❌ Error DETALLADO importando S&P 500: {e}")
        return 0

# --- BARRA LATERAL ---
with st.sidebar:
    st.header("🎮 Panel de Control")
    
    lista_opciones = cargar_tickers()
    ticker_seleccionado = st.selectbox(f"Selecciona ({len(lista_opciones)} disponibles):", lista_opciones)
    
    st.divider()
    
    # SECCIÓN AGREGAR MANUAL
    st.subheader("➕ Gestión de Lista")
    nuevo_input = st.text_input("Agregar manual (ej: NFLX)").upper()
    if st.button("Agregar a la Lista"):
        if nuevo_input:
            with st.spinner(f"Verificando {nuevo_input}..."):
                if ingesta.descargar_datos(nuevo_input):
                    guardar_nuevo_ticker(nuevo_input)
                    st.success("¡Agregado!")
                    time.sleep(1)
                    st.rerun()
                else:
                    st.error("No existe.")

    # --- NUEVO BOTÓN PARA CARGA MASIVA ---
    # El usuario solo verá una cajita que dice "⚙️ Configuración Avanzada"
    with st.expander("⚙️ Configuración Avanzada"):
        
        st.write("Solo usar para actualizar la lista maestra:")
        
        if st.button("🇺🇸 Recargar S&P 500 (Wikipedia)"):
            with st.spinner("Conectando con Wikipedia..."):
                cantidad = importar_sp500()
                if cantidad > 0:
                    st.success(f"¡Lista actualizada con {cantidad} empresas!")
                    time.sleep(2)
                    st.rerun()
                else:
                    st.error("Error en la conexión.")
            
    st.divider()
    
    # EJECUTAR PIPELINE
    st.write(f"Operaciones sobre: **{ticker_seleccionado}**")
    if st.button("🔄 Ejecutar Pipeline"):
        with st.status(f"Procesando {ticker_seleccionado}...", expanded=True) as status:
            st.write("1️⃣ Descargando datos...")
            if ingesta.descargar_datos(ticker_seleccionado):
                st.write("✅ Descarga completa.")
                st.write("2️⃣ Procesando con Spark...")
                if procesamiento.procesar_datos(ticker_seleccionado):
                    status.update(label="¡Pipeline completado!", state="complete", expanded=False)
                    time.sleep(1)
                    st.rerun()
                else:
                    status.update(label="Error en Spark", state="error")
            else:
                status.update(label="Error en la descarga", state="error")

# --- CUERPO PRINCIPAL ---
st.title(f"📈 Análisis de Tendencia: {ticker_seleccionado}")
archivo_resultado = f"{ticker_seleccionado}_resultado.parquet"
try:
    df = pd.read_parquet(archivo_resultado)
    df['Date'] = pd.to_datetime(df['Date'])
    df = df.sort_values('Date', ascending=False)    
    
    col1, col2, col3 = st.columns(3)
    ultimo = df.iloc[0]
    
    with col1:
        st.metric("Precio Cierre", f"${ultimo['Close']:.2f}")
    with col2:
        st.metric("Media Móvil (20d)", f"${ultimo['Promedio_20dias']:.2f}")
    with col3:
        color = "green" if "ALCISTA" in ultimo['Tendencia'] else "red"
        st.markdown(f":{color}[## {ultimo['Tendencia']}]")

    st.subheader("Gráfico de Cruce de Medias")
    grafico_df = df.set_index('Date')[['Close', 'Promedio_20dias']]
    st.line_chart(grafico_df, color=["#000000", "#0000FF"])

    st.subheader("Datos Recientes")
    def colorear(val):
        color = '#ffcdd2' if 'BAJISTA' in val else '#c8e6c9'
        return f'background-color: {color}; color: black'

    st.dataframe(
        df.head(15).style.map(colorear, subset=['Tendencia']),
        use_container_width=True
    )

except FileNotFoundError:
    st.warning(f"⚠️ Aún no hay datos procesados para **{ticker_seleccionado}**.")
    st.info("👈 Presiona 'Ejecutar Pipeline' en la barra lateral.")