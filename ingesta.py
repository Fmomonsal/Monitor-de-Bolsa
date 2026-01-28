import yfinance as yf
import pandas as pd
import os

def descargar_datos(ticker):
    """Descarga datos, limpia, valida y guarda en Parquet (Compatible con Spark)"""
    print(f"⬇️ Descargando datos para: {ticker}...")
    
    try:
        datos = yf.download(ticker, period="1y", interval="1d", auto_adjust=True, progress=False)
        
        if not datos.empty:
            # --- PASO 1: LIMPIEZA ---
            if isinstance(datos.columns, pd.MultiIndex):
                datos.columns = datos.columns.get_level_values(0)
            
            datos = datos.reset_index()
            datos.rename(columns={datos.columns[0]: "Date"}, inplace=True)

            # --- PASO 2: VALIDACIONES ---
            if datos.isnull().mean().max() > 0.1:
                print(f"❌ Datos de {ticker} descartados: Demasiados nulos.")
                return False
            
            if (datos['Close'] < 0).any():
                print(f"❌ Datos de {ticker} corruptos: Precios negativos.")
                return False

            
            # Convertimos la fecha de Nanosegundos (ns) a Microsegundos (us). Esto hace que el archivo Parquet sea compatible con Spark
            datos['Date'] = datos['Date'].astype('datetime64[us]')

            # --- PASO 3: GUARDADO ---
            nombre_archivo = f"{ticker}_raw.parquet"
            datos.to_parquet(nombre_archivo, index=False, allow_truncated_timestamps=True)
            
            print(f"✅ Datos guardados (Spark-Ready): {nombre_archivo}")
            return True
            
        else:
            print(f"❌ No se encontraron datos para {ticker}")
            return False
            
    except Exception as e:
        print(f"❌ Error descargando {ticker}: {e}")
        return False

if __name__ == "__main__":
    descargar_datos("AAPL")