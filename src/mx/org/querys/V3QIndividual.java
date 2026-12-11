package mx.org.querys;

import Conexion.ConexionH2;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

public class V3QIndividual {

private static final Logger LOG = Logger.getLogger(V3QIndividual.class.getName());

    private String sql;
    private ArrayList<String[]> Array;
    
 public ArrayList<String[]> Individual_ValFechas(Connection con) {
        Array = new ArrayList<>();
        sql = "WITH DATOS AS (\n" +
"    SELECT\n" +
"        CLAVE_ORGANO,\n" +
"        EXPEDIENTE_CLAVE,\n" + 
"        CAST(FECHA_PRES_DEMANDA AS DATE) AS FECHA_PRES_DEMANDA,\n" +
"        CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) AS FECHA_APERTURA_EXPEDIENTE,\n" +
"        CAST(FECHA_ADMI_DEMANDA AS DATE) AS FECHA_ADMI_DEMANDA,\n" +
"        CAST(FECHA_DEPURACION AS DATE) AS FECHA_DEPURACION,\n" +
"        CAST(FECHA_AUDIENCIA_PRELIM AS DATE) AS FECHA_AUDIENCIA_PRELIM,\n" +
"        CAST(FECHA_AUDIENCIA_JUICIO AS DATE) AS FECHA_AUDIENCIA_JUICIO,\n" +
"        CAST(FECHA_ACTO_PROCESAL AS DATE) AS FECHA_ACTO_PROCESAL,\n" +
"        CAST(FECHA_DICTO_RESOLUCION_AD AS DATE) AS FECHA_DICTO_RESOLUCION_AD,\n" +
"        CAST(FECHA_RESOLUCION_TA AS DATE) AS FECHA_RESOLUCION_TA,\n" +
"        CAST(FECHA_DICTO_RESOLUCION_AP AS DATE) AS FECHA_DICTO_RESOLUCION_AP,\n" +
"        CAST(FECHA_DICTO_RESOLUCION_AJ AS DATE) AS FECHA_DICTO_RESOLUCION_AJ\n" +
"    FROM V3_TR_INDIVIDUALJL ),\n" +
"FECHAS AS (\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_PRES_DEMANDA (FECHA PRESENTACION DE LA DEMANDA)' AS CAMPO, 1 AS ORDEN, FECHA_PRES_DEMANDA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_PRES_DEMANDA IS NOT NULL\n" +
"      AND FECHA_PRES_DEMANDA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_APERTURA_EXPEDIENTE (FECHA APERTURA DEL EXPEDIENTE)' AS CAMPO, 2 AS ORDEN, FECHA_APERTURA_EXPEDIENTE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_APERTURA_EXPEDIENTE IS NOT NULL\n" +
"      AND FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_ADMI_DEMANDA (FECHA ADMISION DE LA DEMANDA)' AS CAMPO, 3 AS ORDEN, FECHA_ADMI_DEMANDA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ADMI_DEMANDA IS NOT NULL\n" +
"      AND FECHA_ADMI_DEMANDA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_DEPURACION (FECHA DE AUTO DEPURACION)' AS CAMPO, 4 AS ORDEN, FECHA_DEPURACION AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DEPURACION IS NOT NULL\n" +
"      AND FECHA_DEPURACION <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_AUDIENCIA_PRELIM (FECHA AUDIENCIA PRELIMINAR)' AS CAMPO, 5 AS ORDEN, FECHA_AUDIENCIA_PRELIM AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_AUDIENCIA_PRELIM IS NOT NULL\n" +
"      AND FECHA_AUDIENCIA_PRELIM <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_AUDIENCIA_JUICIO (FECHA AUDIENCIA DE JUICIO)' AS CAMPO, 6 AS ORDEN, FECHA_AUDIENCIA_JUICIO AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_AUDIENCIA_JUICIO IS NOT NULL\n" +
"      AND FECHA_AUDIENCIA_JUICIO <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ACTO_PROCESAL (FECHA ULTIMO ACTO PROCESAL)' AS CAMPO, 7 AS ORDEN, FECHA_ACTO_PROCESAL AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ACTO_PROCESAL IS NOT NULL\n" +
"      AND FECHA_ACTO_PROCESAL <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_DICTO_RESOLUCION_AD (FECHA DICTO RESOLUCION EN FASE AUTO DEPURACION)' AS CAMPO, 8 AS ORDEN, FECHA_DICTO_RESOLUCION_AD AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DICTO_RESOLUCION_AD IS NOT NULL\n" +
"      AND FECHA_DICTO_RESOLUCION_AD <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_RESOLUCION_TA (FECHA DICTO RESOLUCION EN TRAMITACION SIN AUDIENCIAS)' AS CAMPO, 9 AS ORDEN, FECHA_RESOLUCION_TA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_RESOLUCION_TA IS NOT NULL\n" +
"      AND FECHA_RESOLUCION_TA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_DICTO_RESOLUCION_AP (FECHA DICTO RESOLUCION EN FASE AUDIENCIA PRELIMINAR)' AS CAMPO, 10 AS ORDEN, FECHA_DICTO_RESOLUCION_AP AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DICTO_RESOLUCION_AP IS NOT NULL\n" +
"      AND FECHA_DICTO_RESOLUCION_AP <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_DICTO_RESOLUCION_AJ (FECHA DICTO RESOLUCION EN FASE AUDIENCIA DE JUICIO)' AS CAMPO, 11 AS ORDEN, FECHA_DICTO_RESOLUCION_AJ AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DICTO_RESOLUCION_AJ IS NOT NULL\n" +
"      AND FECHA_DICTO_RESOLUCION_AJ <> DATE '1899-09-09'\n" +
")\n" +
"SELECT\n" +
"    A.CLAVE_ORGANO,\n" +
"    A.EXPEDIENTE_CLAVE,\n" +
"    'V3_TR_INDIVIDUALJL' AS TABLA,\n" +
"    A.CAMPO AS CAMPO_ANTERIOR,\n" +
"    B.CAMPO AS CAMPO_POSTERIOR,\n" +
"    FORMATDATETIME(A.FECHA, 'dd/MM/yyyy') AS FECHA_ANTERIOR,\n" +
"    FORMATDATETIME(B.FECHA, 'dd/MM/yyyy') AS FECHA_POSTERIOR,\n" +
"    DATEDIFF('DAY', B.FECHA, A.FECHA) AS DIFERENCIA_DIAS,\n" +
"    A.CAMPO || ' no puede ser mayor a ' || B.CAMPO AS DETALLE\n" + 
"FROM FECHAS A\n" +
"INNER JOIN FECHAS B\n" +
"    ON  \n" +
"    A.CLAVE_ORGANO = B.CLAVE_ORGANO\n" +
"   AND A.EXPEDIENTE_CLAVE = B.EXPEDIENTE_CLAVE\n" +
"   AND A.ORDEN < B.ORDEN\n" +
"WHERE A.FECHA > B.FECHA\n" +
"ORDER BY A.CLAVE_ORGANO, A.EXPEDIENTE_CLAVE, A.ORDEN, B.ORDEN";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("DETALLE")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Individual_ValFechas", ex);
        }

        return Array;
    }    
    
    
    public ArrayList<String[]> IndividualFechaAperturaMenor2020(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT \n" +
"    CLAVE_ORGANO,\n" +
"    EXPEDIENTE_CLAVE,\n" +
"    TO_CHAR(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy')FECHA_APERTURA_EXPEDIENTE\n" +
"FROM V3_TR_INDIVIDUALJL\n" +
"WHERE FECHA_APERTURA_EXPEDIENTE <  '2020-01-01'\n" +
"  AND MOD(YEAR(FECHA_APERTURA_EXPEDIENTE), 100) <> 99\n";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }

    
     public ArrayList<String[]> FECHA_APERTURA_NI(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE,COMENTARIOS\n" +
"FROM V3_TR_INDIVIDUALJL\n" +
"WHERE FECHA_APERTURA_EXPEDIENTE='1899-09-09'";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
     
      public ArrayList<String[]> FASE_SOLI_NI(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, DECODE(ESTATUS_DEMANDA, 1 , 'Admitida') AS ESTATUS_DEMANDA,  DECODE(ESTATUS_EXPEDIENTE, 1, 'Solucionado' ) AS ESTATUS_EXPEDIENTE, NVL(DECODE(FASE_SOLI_EXPEDIENTE, 99, 'No identificado'),'Null') as FASE_SOLI_EXPEDIENTE, COMENTARIOS\n" +
"FROM V3_TR_INDIVIDUALJL\n" +
"WHERE (FASE_SOLI_EXPEDIENTE = 99\n" +
"       OR FASE_SOLI_EXPEDIENTE IS NULL) AND ESTATUS_DEMANDA=1 AND ESTATUS_EXPEDIENTE=1\n";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
     
     
     public ArrayList<String[]> FECHA_ACTO_PROCESAL_NI(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_ACTO_PROCESAL,COMENTARIOS\n" +
"FROM V3_TR_INDIVIDUALJL\n" +
"WHERE FECHA_ACTO_PROCESAL='1899-09-09'";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ACTO_PROCESAL"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
     
      public ArrayList<String[]> Fecha_Audiencia_Preliminar(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT SUBSTR(CLAVE_ORGANO,0,2) AS ENTIDAD, CLAVE_ORGANO,EXPEDIENTE_CLAVE, AUDIENCIA_PRELIM, AUDIENCIA_JUICIO, FECHA_AUDIENCIA_PRELIM, FECHA_AUDIENCIA_JUICIO, COMENTARIOS\n"
                + "FROM V3_TR_INDIVIDUALJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 1\n"
                + "    AND FECHA_AUDIENCIA_PRELIM > FECHA_AUDIENCIA_JUICIO\n"
                + "    AND FECHA_AUDIENCIA_PRELIM <> TO_DATE('09/09/1899','DD/MM/YYYY')\n"
                + "    AND FECHA_AUDIENCIA_JUICIO <> TO_DATE('09/09/1899','DD/MM/YYYY')\n";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ACTO_PROCESAL"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
    
    // =========================
    // 1) Año judicial Campeche
    // =========================
    public ArrayList<String[]> Año_JudicialCampeche(Connection con) {
        Array = new ArrayList<>();

        // NOTA: Aquí conservo tu lógica, pero en H2:
        // - YEAR(fecha) para sacar año
        // - concatenación con || para armar fechas
        // - DATE 'YYYY-MM-DD' para comparaciones si aplica
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE)+1 AS VARCHAR) AS FECHA_APERTURA_ANIO_SIG, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_INDIVIDUALJL" +
            ") x " +
            "WHERE x.FECHA_APERTURA_ANIO <> x.EXPE_ANIO " +
            "AND x.FECHA_APERTURA_EXPEDIENTE NOT BETWEEN " +
            "    PARSEDATETIME('01/09/' || x.FECHA_APERTURA_ANIO, 'dd/MM/yyyy') " +
            "    AND PARSEDATETIME('01/08/' || x.FECHA_APERTURA_ANIO_SIG, 'dd/MM/yyyy')";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTES")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }

    // ==========================================
    // 2) Año diferente Campeche (2020-2022 etc)
    // ==========================================
    public ArrayList<String[]> Año_DIF_Campeche(Connection con) {
        Array = new ArrayList<>();

        // Aquí quité el filtro PValidacion.AñoJuridico.
        // Si quieres seguir excluyendo años, pon IN('2020','2021','2022'...)
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_INDIVIDUALJL" +
            ") x " +
            "WHERE x.FECHA_APERTURA_ANIO <> x.EXPE_ANIO";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTES")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_DIF_Campeche", ex);
        }

        return Array;
    }

    // ======================================
    // 3) Año apertura vs año en expediente NE
    // ======================================
    public ArrayList<String[]> Año_Expe_IndividualNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES, " +
            "       COMENTARIOS " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO, " +
            "          COMENTARIOS " +
            "   FROM V3_TR_INDIVIDUALJL" +
            ") x " +
            "WHERE x.FECHA_APERTURA_ANIO <> x.EXPE_ANIO " +
            "AND x.EXPE_ANIO NOT IN ('2020','2021','2022','2023','2024','2025')";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTES"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_Expe_IndividualNE", ex);
        }

        return Array;
    }

    // ==========================
    // 4) Fechas futuras (varias)
    // ==========================
public ArrayList<String[]> FECHA_APERTURA_EXPEDIENTE_FUT(Connection con) {
        return fechaFutura("FECHA_APERTURA_EXPEDIENTE", "FECHA_APERTURA_EXPEDIENTE", con);
    }

    public ArrayList<String[]> FECHA_PRES_DEMANDA_FUT(Connection con) {
        return fechaFutura("FECHA_PRES_DEMANDA", "FECHA_PRES_DEMANDA", con);
    }

    public ArrayList<String[]> FECHA_ADMI_DEMANDA_FUT(Connection con) {
        return fechaFutura("FECHA_ADMI_DEMANDA", "FECHA_ADMI_DEMANDA", con);
    }

    public ArrayList<String[]> FECHA_DEPURACION_FUT(Connection con) {
        return fechaFutura("FECHA_DEPURACION", "FECHA_DEPURACION", con);
    }

    public ArrayList<String[]> FECHA_AUDIENCIA_PRELIM_FUT(Connection con) {
        return fechaFutura("FECHA_AUDIENCIA_PRELIM", "FECHA_AUDIENCIA_PRELIM", con);
    }

    public ArrayList<String[]> FECHA_AUDIENCIA_JUICIO_FUT(Connection con) {
        return fechaFutura("FECHA_AUDIENCIA_JUICIO", "FECHA_AUDIENCIA_JUICIO", con);
    }

    public ArrayList<String[]> FECHA_ACTO_PROCESAL_FUT(Connection con) {
        return fechaFutura("FECHA_ACTO_PROCESAL", "FECHA_ACTO_PROCESAL", con);
    }

    public ArrayList<String[]> FECHA_DICTO_RESOLUCION_AD_FUT(Connection con) {
        return fechaFutura("FECHA_DICTO_RESOLUCION_AD", "FECHA_DICTO_RESOLUCION_AD", con);
    }

    public ArrayList<String[]> FECHA_RESOLUCION_TA_FUT(Connection con) {
        return fechaFutura("FECHA_RESOLUCION_TA", "FECHA_RESOLUCION_TA", con);
    }

    public ArrayList<String[]> FECHA_DICTO_RESOLUCION_AP_FUT(Connection con) {
        return fechaFutura("FECHA_DICTO_RESOLUCION_AP", "FECHA_DICTO_RESOLUCION_AP", con);
    }

    public ArrayList<String[]> FECHA_DICTO_RESOLUCION_AJ_FUT(Connection con) {
        return fechaFutura("FECHA_DICTO_RESOLUCION_AJ", "FECHA_DICTO_RESOLUCION_AJ",con);
    }

    private ArrayList<String[]> fechaFutura(String campoFecha, String alias,Connection con) {
        ArrayList<String[]> out = new ArrayList<>();

        // Si el campo es DATE/TIMESTAMP:
        // - Comparar directo > CURRENT_DATE
        // - Excluir sentinela 1899-09-09
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(" + campoFecha + ",'dd/MM/yyyy') AS " + alias + " " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE " + campoFecha + " > CURRENT_DATE " +
            "  AND " + campoFecha + " <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                out.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString(alias)
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en fechaFutura(" + campoFecha + ")", ex);
        }

        return out;
    }

    // ==========================
    // 5) Duplicidad de expediente
    // ==========================
    public ArrayList<String[]> Duplicidad_expediente(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE " +
            "FROM V3_TR_INDIVIDUALJL t " +
            "WHERE (t.CLAVE_ORGANO || REGEXP_REPLACE(t.EXPEDIENTE_CLAVE, '[^0-9]', '') ) IN (" +
            "   SELECT (CLAVE_ORGANO || EXP2 ) FROM (" +
            "       SELECT CLAVE_ORGANO,  REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS EXP2, COUNT(*) AS CUENTA " +
            "       FROM V3_TR_INDIVIDUALJL " +
            "       GROUP BY CLAVE_ORGANO,  REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') " +
            "   ) x WHERE x.CUENTA > 1" +
            ") " +
            "ORDER BY CLAVE_ORGANO, REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '')";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Duplicidad_expediente", ex);
        }

        return Array;
    }

    // ==================================
    // 6) Presentación vs apertura (NE)
    // ==================================
    public ArrayList<String[]> Fecha_PresentacionNE(Connection con) {
        Array = new ArrayList<>();

        // Si FECHA_APERTURA_EXPEDIENTE y FECHA_PRES_DEMANDA son DATE:
        // comparamos directo sin to_date()
        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_APERTURA_EXPEDIENTE < FECHA_PRES_DEMANDA " +
            "  AND FECHA_PRES_DEMANDA <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_PRES_DEMANDA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_PresentacionNE", ex);
        }

        return Array;
    }

    // ======================================================
    // 7) Admisión < Presentación (NE)  (sin filtros)
    // ======================================================
    public ArrayList<String[]> Fecha_PresentacionAdmiNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_ADMI_DEMANDA,'dd/MM/yyyy') AS FECHA_ADMI_DEMANDA, " +
            "       FORMATDATETIME(FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_ADMI_DEMANDA < FECHA_PRES_DEMANDA " +
            "  AND FECHA_PRES_DEMANDA <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ADMI_DEMANDA"),
                    rs.getString("FECHA_PRES_DEMANDA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_PresentacionAdmiNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 8) Admisión < Apertura (NE) (sin filtros)
    // ==========================================
    public ArrayList<String[]> Fecha_Admi_demandaNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_ADMI_DEMANDA,'dd/MM/yyyy') AS FECHA_ADMI_DEMANDA, " +
            "       COMENTARIOS " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_ADMI_DEMANDA <> DATE '1899-09-09' " +
            "  AND FECHA_ADMI_DEMANDA < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_ADMI_DEMANDA"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Admi_demandaNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 9) Depuración <= Apertura (NE) (sin filtros)
    // ==========================================
    public ArrayList<String[]> Fecha_DepuracionNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DEPURACION,'dd/MM/yyyy') AS FECHA_DEPURACION " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_DEPURACION <> DATE '1899-09-09' " +
            "  AND FECHA_DEPURACION <= FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DEPURACION")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_DepuracionNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 10) Aud prelim <= Apertura (NE) (sin filtros)
    // ==========================================
    public ArrayList<String[]> Fecha_Audiencia_PrelimNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_AUDIENCIA_PRELIM,'dd/MM/yyyy') AS FECHA_AUDIENCIA_PRELIM " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_AUDIENCIA_PRELIM <> DATE '1899-09-09' " +
            "  AND FECHA_AUDIENCIA_PRELIM <= FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_AUDIENCIA_PRELIM")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Audiencia_PrelimNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 11) Aud juicio <= Apertura (NE) (sin filtros)
    // ==========================================
    public ArrayList<String[]> Fecha_Audiencia_JuicioNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_AUDIENCIA_JUICIO,'dd/MM/yyyy') AS FECHA_AUDIENCIA_JUICIO " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_AUDIENCIA_JUICIO <> DATE '1899-09-09' " +
            "  AND FECHA_AUDIENCIA_JUICIO <= FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_AUDIENCIA_JUICIO")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Audiencia_JuicioNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 12) Acto procesal < Apertura (NE) (sin filtros)
    // ==========================================
    public ArrayList<String[]> Fecha_Acto_procesalNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_ACTO_PROCESAL,'dd/MM/yyyy') AS FECHA_ACTO_PROCESAL " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_ACTO_PROCESAL <> DATE '1899-09-09' " +
            "  AND FECHA_ACTO_PROCESAL < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_ACTO_PROCESAL")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Acto_procesalNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 13) Dicto resolución AD < Apertura (NE)
    // ==========================================
    public ArrayList<String[]> Fecha_Dicto_Resolucion_AdNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DICTO_RESOLUCION_AD,'dd/MM/yyyy') AS FECHA_DICTO_RESOLUCION_AD " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_DICTO_RESOLUCION_AD <> DATE '1899-09-09' " +
            "  AND FECHA_DICTO_RESOLUCION_AD < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DICTO_RESOLUCION_AD")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Dicto_Resolucion_AdNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 14) Resolución TA < Apertura (NE)
    // ==========================================
    public ArrayList<String[]> Fecha_Resolucion_TaNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_RESOLUCION_TA,'dd/MM/yyyy') AS FECHA_RESOLUCION_TA " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_RESOLUCION_TA <> DATE '1899-09-09' " +
            "  AND FECHA_RESOLUCION_TA < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_RESOLUCION_TA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Resolucion_TaNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 15) Resolución AP < Apertura (NE)
    // ==========================================
    public ArrayList<String[]> Fecha_Resolucion_ApNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DICTO_RESOLUCION_AP,'dd/MM/yyyy') AS FECHA_DICTO_RESOLUCION_AP " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_DICTO_RESOLUCION_AP <> DATE '1899-09-09' " +
            "  AND FECHA_DICTO_RESOLUCION_AP < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DICTO_RESOLUCION_AP")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Resolucion_ApNE", ex);
        }

        return Array;
    }

    // ==========================================
    // 16) Resolución AJ < Apertura (NE)
    // ==========================================
    public ArrayList<String[]> Fecha_Resolucion_AjNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DICTO_RESOLUCION_AJ,'dd/MM/yyyy') AS FECHA_DICTO_RESOLUCION_AJ " +
            "FROM V3_TR_INDIVIDUALJL " +
            "WHERE FECHA_DICTO_RESOLUCION_AJ <> DATE '1899-09-09' " +
            "  AND FECHA_DICTO_RESOLUCION_AJ < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DICTO_RESOLUCION_AJ")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Resolucion_AjNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 17) Cruces con Audiencias (sin filtros, tipo_proced = 2)
    // =========================================================
    public ArrayList<String[]> Fecha_Aud_Presentacion(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(P.FECHA_AUDIEN_CELEBRADA,'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(S.FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_INDIVIDUALJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 2 " +
            "  AND P.FECHA_AUDIEN_CELEBRADA <> DATE '1899-09-09' " +
            "  AND S.FECHA_PRES_DEMANDA <> DATE '1899-09-09' " +
            "  AND P.FECHA_AUDIEN_CELEBRADA < S.FECHA_PRES_DEMANDA";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_AUDIEN_CELEBRADA"),
                    rs.getString("FECHA_PRES_DEMANDA"),
                    rs.getString("ID_AUDIENCIA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Aud_Presentacion", ex);
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Aud_Apertura(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(P.FECHA_AUDIEN_CELEBRADA,'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(S.FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_INDIVIDUALJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 2 " +
            "  AND P.FECHA_AUDIEN_CELEBRADA <> DATE '1899-09-09' " +
            "  AND S.FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09' " +
            "  AND P.FECHA_AUDIEN_CELEBRADA < S.FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_AUDIEN_CELEBRADA"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("ID_AUDIENCIA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Aud_Apertura", ex);
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Aud_Admision(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(P.FECHA_AUDIEN_CELEBRADA,'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(S.FECHA_ADMI_DEMANDA,'dd/MM/yyyy') AS FECHA_ADMI_DEMANDA, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_INDIVIDUALJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 2 " +
            "  AND P.FECHA_AUDIEN_CELEBRADA <> DATE '1899-09-09' " +
            "  AND S.FECHA_ADMI_DEMANDA <> DATE '1899-09-09' " +
            "  AND P.FECHA_AUDIEN_CELEBRADA < S.FECHA_ADMI_DEMANDA";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_AUDIEN_CELEBRADA"),
                    rs.getString("FECHA_ADMI_DEMANDA"),
                    rs.getString("ID_AUDIENCIA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Aud_Admision", ex);
        }

        return Array;
    }
}
