package mx.org.querys;

import Conexion.ConexionH2;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

public class V3QOrdinario {

    private static final Logger LOG = Logger.getLogger(V3QOrdinario.class.getName());

    private String sql;
    private ArrayList<String[]> Array;
     public ArrayList<String[]> Ordinario_ValFechas(Connection con) {
        Array = new ArrayList<>();
        sql = "WITH DATOS AS (\n" +
"    SELECT\n" +
"        CLAVE_ORGANO,\n" +
"        EXPEDIENTE_CLAVE,\n" + 
"        CAST(FECHA_PRES_DEMANDA AS DATE) AS FECHA_PRES_DEMANDA,\n" +
"        CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) AS FECHA_APERTURA_EXPEDIENTE,\n" +
"        CAST(FECHA_ADMI_DEMANDA AS DATE) AS FECHA_ADMI_DEMANDA,\n" +
"        CAST(FECHA_AUDIENCIA_PRELIM AS DATE) AS FECHA_AUDIENCIA_PRELIM,\n" +
"        CAST(FECHA_AUDIENCIA_JUICIO AS DATE) AS FECHA_AUDIENCIA_JUICIO,\n" +
"        CAST(FECHA_ACTO_PROCESAL AS DATE) AS FECHA_ACTO_PROCESAL,\n" +
"        CAST(FECHA_DICTO_RESOLUCIONFE AS DATE) AS FECHA_DICTO_RESOLUCIONFE,\n" +
"        CAST(FECHA_DICTO_RESOLUCIONAP AS DATE) AS FECHA_DICTO_RESOLUCIONAP,\n" +
"        CAST(FECHA_RESOLUCIONAJ AS DATE) AS FECHA_RESOLUCIONAJ\n" +
"    FROM V3_TR_ORDINARIOJL ),\n" +
"FECHAS AS (\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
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
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ADMI_DEMANDA (FECHA ADMISION DE LA DEMANDA)' AS CAMPO, 3 AS ORDEN, FECHA_ADMI_DEMANDA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ADMI_DEMANDA IS NOT NULL\n" +
"      AND FECHA_ADMI_DEMANDA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_AUDIENCIA_PRELIM (FECHA AUDIENCIA PRELIMINAR)' AS CAMPO, 4 AS ORDEN, FECHA_AUDIENCIA_PRELIM AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_AUDIENCIA_PRELIM IS NOT NULL\n" +
"      AND FECHA_AUDIENCIA_PRELIM <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_AUDIENCIA_JUICIO (FECHA AUDIENCIA DE JUICIO)' AS CAMPO, 5 AS ORDEN, FECHA_AUDIENCIA_JUICIO AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_AUDIENCIA_JUICIO IS NOT NULL\n" +
"      AND FECHA_AUDIENCIA_JUICIO <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ACTO_PROCESAL (FECHA ULTIMO ACTO PROCESAL)' AS CAMPO, 6 AS ORDEN, FECHA_ACTO_PROCESAL AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ACTO_PROCESAL IS NOT NULL\n" +
"      AND FECHA_ACTO_PROCESAL <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_DICTO_RESOLUCIONFE (FECHA DICTO RESOLUCION EN FASE ESCRITA)' AS CAMPO, 7 AS ORDEN, FECHA_DICTO_RESOLUCIONFE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DICTO_RESOLUCIONFE IS NOT NULL\n" +
"      AND FECHA_DICTO_RESOLUCIONFE <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_DICTO_RESOLUCIONAP (FECHA DICTO RESOLUCION EN FASE AUDIENCIA PRELIMINAR)' AS CAMPO, 8 AS ORDEN, FECHA_DICTO_RESOLUCIONAP AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_DICTO_RESOLUCIONAP IS NOT NULL\n" +
"      AND FECHA_DICTO_RESOLUCIONAP <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_RESOLUCIONAJ (FECHA DICTO RESOLUCION EN FASE AUDIENCIA DE JUICIO)' AS CAMPO, 9 AS ORDEN, FECHA_RESOLUCIONAJ AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_RESOLUCIONAJ IS NOT NULL\n" +
"      AND FECHA_RESOLUCIONAJ <> DATE '1899-09-09'\n" +
")\n" +
"SELECT\n" +
"    A.CLAVE_ORGANO,\n" +
"    A.EXPEDIENTE_CLAVE,\n" +
"    'V3_TR_ORDINARIOJL' AS TABLA,\n" +
"    A.CAMPO AS CAMPO_ANTERIOR,\n" +
"    B.CAMPO AS CAMPO_POSTERIOR,\n" +
"    FORMATDATETIME(A.FECHA, 'dd/MM/yyyy') AS FECHA_ANTERIOR,\n" +
"    FORMATDATETIME(B.FECHA, 'dd/MM/yyyy') AS FECHA_POSTERIOR,\n" +
"    DATEDIFF('DAY', B.FECHA, A.FECHA) AS DIFERENCIA_DIAS,\n" +
"    A.CAMPO || ' no puede ser mayor a ' || B.CAMPO AS DETALLE\n" +
"FROM FECHAS A\n" +
"INNER JOIN FECHAS B\n" +
"    ON \n" +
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
            LOG.log(Level.SEVERE, "Error en Ordinario_ValFechas", ex);
        }

        return Array;
    }
     public ArrayList<String[]> OrdinarioFechaAperturaMenor2020(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT \n" +
"    CLAVE_ORGANO,\n" +
"    EXPEDIENTE_CLAVE,\n" +
"    TO_CHAR(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy')FECHA_APERTURA_EXPEDIENTE\n" +
"FROM V3_TR_ORDINARIOJL\n" +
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
"FROM V3_TR_ORDINARIOJL\n" +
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
"FROM V3_TR_ORDINARIOJL\n" +
"WHERE (FASE_SOLI_EXPEDIENTE = 99\n" +
"       OR FASE_SOLI_EXPEDIENTE IS NULL) AND ESTATUS_DEMANDA=1 AND ESTATUS_EXPEDIENTE=1";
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
"FROM V3_TR_ORDINARIOJL\n" +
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
     
     
    
     
     
     
    // =========================================================
    // 1) Año judicial Campeche (sin filtros)
    // =========================================================
    public ArrayList<String[]> Año_JudicialCampeche(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE)+1 AS VARCHAR) AS FECHA_APERTURA_ANIO_SIG, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_ORDINARIOJL" +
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

    // =========================================================
    // 2) Año diferente Campeche (sin filtros)
    // =========================================================
    public ArrayList<String[]> Año_DIF_Campeche(Connection con) {
        Array = new ArrayList<>();

        // Antes: EXPE_AÑO NOT IN PValidacion.AñoJuridico
        // Aquí lo dejo sin ese filtro (solo detecta año diferente)
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_ORDINARIOJL" +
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

    // =========================================================
    // 3) Año apertura vs año expediente (sin filtros)
    // =========================================================
    public ArrayList<String[]> Año_Expe_OrdinarioNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_ORDINARIOJL" +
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
                    rs.getString("FECHA_APERTURA_EXPEDIENTES")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_Expe_OrdinarioNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 4) Fechas futuras (varias) - sin filtros
    // =========================================================
    public ArrayList<String[]> FECHA_APERTURA_EXPEDIENTE_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_APERTURA_EXPEDIENTE", "FECHA_APERTURA_EXPEDIENTE", con);
    }

    public ArrayList<String[]> FECHA_PRES_DEMANDA_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_PRES_DEMANDA", "FECHA_PRES_DEMANDA", con);
    }

    public ArrayList<String[]> FECHA_ADMI_DEMANDA_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_ADMI_DEMANDA", "FECHA_ADMI_DEMANDA", con);
    }

    public ArrayList<String[]> FECHA_AUDIENCIA_PRELIM_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_AUDIENCIA_PRELIM", "FECHA_AUDIENCIA_PRELIM", con);
    }

    public ArrayList<String[]> FECHA_AUDIENCIA_JUICIO_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_AUDIENCIA_JUICIO", "FECHA_AUDIENCIA_JUICIO", con);
    }

    public ArrayList<String[]> FECHA_ACTO_PROCESAL_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_ACTO_PROCESAL", "FECHA_ACTO_PROCESAL", con);
    }

    public ArrayList<String[]> FECHA_DICTO_RESOLUCIONFE_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_DICTO_RESOLUCIONFE", "FECHA_DICTO_RESOLUCIONFE", con);
    }

    public ArrayList<String[]> FECHA_DICTO_RESOLUCIONAP_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_DICTO_RESOLUCIONAP", "FECHA_DICTO_RESOLUCIONAP", con);
    }

    public ArrayList<String[]> FECHA_RESOLUCIONAJ_FUT(Connection con) {
        return fechaFuturaOrdinario("FECHA_RESOLUCIONAJ", "FECHA_RESOLUCIONAJ", con);
    }

    private ArrayList<String[]> fechaFuturaOrdinario(String campoFecha, String alias, Connection con) {
        ArrayList<String[]> out = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(" + campoFecha + ",'dd/MM/yyyy') AS " + alias + " " +
            "FROM V3_TR_ORDINARIOJL " +
            "WHERE " + campoFecha + " > CURRENT_DATE " +
            "  AND " + campoFecha + " <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                out.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA: MODIFICAR CLASE PRINCIPAL
                    rs.getString(alias)
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en fechaFuturaOrdinario(" + campoFecha + ")", ex);
        }

        return out;
    }

    // =========================================================
    // 5) Duplicidad expediente (sin filtros)
    // =========================================================
    public ArrayList<String[]> Duplicidad_expediente(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE " +
            "FROM V3_TR_ORDINARIOJL t " +
            "WHERE (t.CLAVE_ORGANO || REGEXP_REPLACE(t.EXPEDIENTE_CLAVE, '[^0-9]', '') ) IN (" +
            "   SELECT (CLAVE_ORGANO || EXP2 ) FROM (" +
            "       SELECT CLAVE_ORGANO,  REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS EXP2, COUNT(*) AS CUENTA " +
            "       FROM V3_TR_ORDINARIOJL " +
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

    // =========================================================
    // 6) Apertura < Presentación (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_PresentacionNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA " +
            "FROM V3_TR_ORDINARIOJL " +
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

    // =========================================================
    // 7) Admisión < Presentación (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_PresentacionAdmiNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_ADMI_DEMANDA,'dd/MM/yyyy') AS FECHA_ADMI_DEMANDA, " +
            "       FORMATDATETIME(FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA " +
            "FROM V3_TR_ORDINARIOJL " +
            "WHERE FECHA_ADMI_DEMANDA < FECHA_PRES_DEMANDA " +
            "  AND FECHA_PRES_DEMANDA <> DATE '1899-09-09' " +
            "  AND FECHA_ADMI_DEMANDA <> DATE '1899-09-09'";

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

    // =========================================================
    // 8) Acto procesal < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Acto_ProcesalNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_ACTO_PROCESAL,'dd/MM/yyyy') AS FECHA_ACTO_PROCESAL " +
            "FROM V3_TR_ORDINARIOJL " +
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
            LOG.log(Level.SEVERE, "Error en Fecha_Acto_ProcesalNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 9) Admisión < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Admi_demandaNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_ADMI_DEMANDA,'dd/MM/yyyy') AS FECHA_ADMI_DEMANDA " +
            "FROM V3_TR_ORDINARIOJL " +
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
                    rs.getString("FECHA_ADMI_DEMANDA")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Admi_demandaNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 10) Audiencia juicio <= Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Audiencia_JuicioNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_AUDIENCIA_JUICIO,'dd/MM/yyyy') AS FECHA_AUDIENCIA_JUICIO " +
            "FROM V3_TR_ORDINARIOJL " +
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

    // =========================================================
    // 11) Audiencia prelim <= Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Audiencia_PrelimNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_AUDIENCIA_PRELIM,'dd/MM/yyyy') AS FECHA_AUDIENCIA_PRELIM " +
            "FROM V3_TR_ORDINARIOJL " +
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

    // =========================================================
    // 12) Dicto Resolución FE < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Dicto_ResolucionFE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DICTO_RESOLUCIONFE,'dd/MM/yyyy') AS FECHA_DICTO_RESOLUCIONFE " +
            "FROM V3_TR_ORDINARIOJL " +
            "WHERE FECHA_DICTO_RESOLUCIONFE <> DATE '1899-09-09' " +
            "  AND FECHA_DICTO_RESOLUCIONFE < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DICTO_RESOLUCIONFE")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Dicto_ResolucionFE", ex);
        }

        return Array;
    }

    // =========================================================
    // 13) Dicto Resolución AP < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Dicto_ResolucionAP(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_DICTO_RESOLUCIONAP,'dd/MM/yyyy') AS FECHA_DICTO_RESOLUCIONAP " +
            "FROM V3_TR_ORDINARIOJL " +
            "WHERE FECHA_DICTO_RESOLUCIONAP <> DATE '1899-09-09' " +
            "  AND FECHA_DICTO_RESOLUCIONAP < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_DICTO_RESOLUCIONAP")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Dicto_ResolucionAP", ex);
        }

        return Array;
    }

    // =========================================================
    // 14) Resolución AJ < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_ResolucionAJ(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_RESOLUCIONAJ,'dd/MM/yyyy') AS FECHA_RESOLUCIONAJ " +
            "FROM V3_TR_ORDINARIOJL " +
            "WHERE FECHA_RESOLUCIONAJ <> DATE '1899-09-09' " +
            "  AND FECHA_RESOLUCIONAJ < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_RESOLUCIONAJ")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_ResolucionAJ", ex);
        }

        return Array;
    }

    // =========================================================
    // 15) Cruces con Audiencias (Ordinario tipo_proced=1)
    // =========================================================
    public ArrayList<String[]> Fecha_Aud_Presentacion(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(P.FECHA_AUDIEN_CELEBRADA,'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(S.FECHA_PRES_DEMANDA,'dd/MM/yyyy') AS FECHA_PRES_DEMANDA, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_ORDINARIOJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 1 " +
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
            "JOIN V3_TR_ORDINARIOJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 1 " +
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
            "JOIN V3_TR_ORDINARIOJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 1 " +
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

    public ArrayList<String[]> Fase_Sol_Escrita(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n"
                + "DECODE(FASE_SOLI_EXPEDIENTE,\n"
                + "       1, 'Audiencia preliminar',\n"
                + "       2, 'Audiencia de juicio',\n"
                + "       3, 'Tramitación por auto de depuración',\n"
                + "       4, 'Tramitación sin audiencias',\n"
                + "       5, 'Emplazamiento a huelga',\n"
                + "       6, 'Prehuelga',\n"
                + "       7, 'Huelga',\n"
                + "       8, 'Audiencia dentro del procedimiento colectivo de naturaleza económica',\n"
                + "       9, 'Fase escrita',\n"
                + "       99, 'No identificado') AS FASE_SOLI_EXPEDIENTE\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 2\n"
                + "  AND AUDIENCIA_JUICIO = 2\n"
                + "  AND ESTATUS_EXPEDIENTE = 1\n"
                + "  AND FASE_SOLI_EXPEDIENTE NOT IN (9,99)";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }
    
     public ArrayList<String[]> Fase_Sol_Escrita2(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO,EXPEDIENTE_CLAVE,FASE_SOLI_EXPEDIENTE,COMENTARIOS FROM V3_TR_ORDINARIOJL\n" +
"WHERE ESTATUS_EXPEDIENTE=1\n" +
"AND FASE_SOLI_EXPEDIENTE=9\n" +
"AND (\n" +
" AUDIENCIA_PRELIM NOT IN (2,9) OR\n" +
"AUDIENCIA_JUICIO NOT IN (2,9))";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fase_Sol_Preliminar(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, DECODE(FASE_SOLI_EXPEDIENTE,\n"
                + "       1, 'Audiencia preliminar',\n"
                + "       2, 'Audiencia de juicio',\n"
                + "       3, 'Tramitación por auto de depuración',\n"
                + "       4, 'Tramitación sin audiencias',\n"
                + "       5, 'Emplazamiento a huelga',\n"
                + "       6, 'Prehuelga',\n"
                + "       7, 'Huelga',\n"
                + "       8, 'Audiencia dentro del procedimiento colectivo de naturaleza económica',\n"
                + "       9, 'Fase escrita',\n"
                + "       99, 'No identificado') AS FASE_SOLI_EXPEDIENTE\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 2\n"
                + "    AND ESTATUS_EXPEDIENTE = 1\n"
                + "AND FASE_SOLI_EXPEDIENTE NOT IN (1,99)";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }
    
     public ArrayList<String[]> Fase_Sol_Preliminar2(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO,EXPEDIENTE_CLAVE,FASE_SOLI_EXPEDIENTE,COMENTARIOS FROM V3_TR_ORDINARIOJL\n" +
"WHERE ESTATUS_EXPEDIENTE=1\n" +
"AND FASE_SOLI_EXPEDIENTE=1\n" +
"AND (\n" +
" AUDIENCIA_PRELIM NOT IN (1,9) OR\n" +
"AUDIENCIA_JUICIO NOT IN (2,9))";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fecha_Audi_Prelimi(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_ACTO_PROCESAL\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 2\n"
                + "    AND ESTATUS_EXPEDIENTE = 2 \n"
                + "    AND FECHA_ACTO_PROCESAL < FECHA_AUDIENCIA_PRELIM\n"
                + "    AND FECHA_ACTO_PROCESAL <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_PRELIM <> TO_DATE('09/09/1899','dd/MM/yyyy')";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ACTO_PROCESAL")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FECHA_ACTO_PROCESAL", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fecha_Dicto_ResolAP(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_DICTO_RESOLUCIONAP\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 2\n"
                + "    AND ESTATUS_EXPEDIENTE = 1 \n"
                + "    AND FECHA_DICTO_RESOLUCIONAP < FECHA_AUDIENCIA_PRELIM\n"
                + "    AND FECHA_DICTO_RESOLUCIONAP <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_PRELIM <> TO_DATE('09/09/1899','dd/MM/yyyy')";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_DICTO_RESOLUCIONAP")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FECHA_DICTO_RESOLUCIONAP", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fase_Sol_Audi_Juicio(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, DECODE(FASE_SOLI_EXPEDIENTE,\n"
                + "       1, 'Audiencia preliminar',\n"
                + "       2, 'Audiencia de juicio',\n"
                + "       3, 'Tramitación por auto de depuración',\n"
                + "       4, 'Tramitación sin audiencias',\n"
                + "       5, 'Emplazamiento a huelga',\n"
                + "       6, 'Prehuelga',\n"
                + "       7, 'Huelga',\n"
                + "       8, 'Audiencia dentro del procedimiento colectivo de naturaleza económica',\n"
                + "       9, 'Fase escrita',\n"
                + "       99, 'No identificado') AS FASE_SOLI_EXPEDIENTE\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 1\n"
                + "    AND ESTATUS_EXPEDIENTE = 1 \n"
                + "    AND FASE_SOLI_EXPEDIENTE NOT IN (2,99)";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }
    
      public ArrayList<String[]> Fase_Sol_Audi_Juicio2(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO,EXPEDIENTE_CLAVE,FASE_SOLI_EXPEDIENTE,COMENTARIOS FROM V3_TR_ORDINARIOJL\n" +
"WHERE ESTATUS_EXPEDIENTE=1\n" +
"AND FASE_SOLI_EXPEDIENTE=2\n" +
"AND (\n" +
" AUDIENCIA_PRELIM NOT IN (1,9) OR\n" +
"AUDIENCIA_JUICIO NOT IN (1,9))";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FASE_SOLI_EXPEDIENTE", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fecha_Audiencia_Preliminar(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_AUDIENCIA_PRELIM\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1 \n"
                + "    AND AUDIENCIA_JUICIO = 1\n"
                + "    AND FECHA_AUDIENCIA_PRELIM > FECHA_AUDIENCIA_JUICIO\n"
                + "    AND FECHA_AUDIENCIA_PRELIM <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_JUICIO <> TO_DATE('09/09/1899','dd/MM/yyyy')";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_AUDIENCIA_PRELIM")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FECHA_AUDIENCIA_PRELIM", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fecha_Acto_Procesal(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_ACTO_PROCESAL\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1\n"
                + "    AND AUDIENCIA_JUICIO = 1\n"
                + "    AND ESTATUS_EXPEDIENTE = 2\n"
                + "    AND (FECHA_ACTO_PROCESAL < FECHA_AUDIENCIA_PRELIM\n"
                + "        OR FECHA_ACTO_PROCESAL < FECHA_AUDIENCIA_JUICIO)\n"
                + "    AND FECHA_ACTO_PROCESAL <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_PRELIM <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_JUICIO <> TO_DATE('09/09/1899','dd/MM/yyyy')";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ACTO_PROCESAL")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FECHA_ACTO_PROCESAL", ex);
        }
        return Array;
    }

    public ArrayList<String[]> Fecha_Resol_Audi_Juicio(Connection con) {
        Array = new ArrayList<>();
        sql = "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_RESOLUCIONAJ\n"
                + "FROM V3_TR_ORDINARIOJL\n"
                + "WHERE AUDIENCIA_PRELIM = 1\n"
                + "    AND AUDIENCIA_JUICIO = 1\n"
                + "    AND ESTATUS_EXPEDIENTE = 1\n"
                + "    AND (FECHA_RESOLUCIONAJ < FECHA_AUDIENCIA_JUICIO)\n"
                + "    AND FECHA_RESOLUCIONAJ <> TO_DATE('09/09/1899','dd/MM/yyyy')\n"
                + "    AND FECHA_AUDIENCIA_JUICIO <> TO_DATE('09/09/1899','dd/MM/yyyy')";

        try (
                PreparedStatement ps = con.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_RESOLUCIONAJ")
                });
            }
        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en FECHA_RESOLUCIONAJ", ex);
        }
        return Array;
    }
}
