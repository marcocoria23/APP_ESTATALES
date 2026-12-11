package mx.org.querys;

import Conexion.ConexionH2;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

public class V3QParaprocesal {

    private static final Logger LOG = Logger.getLogger(V3QParaprocesal.class.getName());

    private String sql;
    private ArrayList<String[]> Array;
    
       public ArrayList<String[]> Paraprocesal_ValFechas(Connection con) {
        Array = new ArrayList<>();
        sql = "WITH DATOS AS (\n" +
"    SELECT\n" +
"        CLAVE_ORGANO,\n" +
"        EXPEDIENTE_CLAVE,\n" + 
"        CAST(FECHA_PRESENTA_SOLI AS DATE) AS FECHA_PRESENTA_SOLI,\n" +
"        CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) AS FECHA_APERTURA_EXPEDIENTE,\n" +
"        CAST(FECHA_ADMISION_SOLI AS DATE) AS FECHA_ADMISION_SOLI,\n" +
"        CAST(FECHA_CONCLUSION_EXPE AS DATE) AS FECHA_CONCLUSION_EXPE\n" +
"    FROM V3_TR_PARAPROCESALJL ),\n" +
"FECHAS AS (\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_PRESENTA_SOLI (FECHA PRESENTACION DE LA SOLICITUD)' AS CAMPO, 1 AS ORDEN, FECHA_PRESENTA_SOLI AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_PRESENTA_SOLI IS NOT NULL\n" +
"      AND FECHA_PRESENTA_SOLI <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_APERTURA_EXPEDIENTE (FECHA APERTURA DEL EXPEDIENTE)' AS CAMPO, 2 AS ORDEN, FECHA_APERTURA_EXPEDIENTE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_APERTURA_EXPEDIENTE IS NOT NULL\n" +
"      AND FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ADMISION_SOLI (FECHA DE ADMISION DE LA SOLICITUD)' AS CAMPO, 3 AS ORDEN, FECHA_ADMISION_SOLI AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ADMISION_SOLI IS NOT NULL\n" +
"      AND FECHA_ADMISION_SOLI <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_CONCLUSION_EXPE (FECHA DE CONCLUSION DEL EXPEDIENTE)' AS CAMPO, 4 AS ORDEN, FECHA_CONCLUSION_EXPE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_CONCLUSION_EXPE IS NOT NULL\n" +
"      AND FECHA_CONCLUSION_EXPE <> DATE '1899-09-09'\n" +
")\n" +
"SELECT\n" +
"    A.CLAVE_ORGANO,\n" +
"    A.EXPEDIENTE_CLAVE,\n" +
"    'V3_TR_PARAPROCESALJL' AS TABLA,\n" +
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
            LOG.log(Level.SEVERE, "Error en credito_ValFechas", ex);
        }

        return Array;
    }
    
     public ArrayList<String[]> ParaprocesalFechaAperturaMenor2020(Connection con) {
        Array = new ArrayList<>();
        sql =
            "SELECT \n" +
"    CLAVE_ORGANO,\n" +
"    EXPEDIENTE_CLAVE,\n" +
"    TO_CHAR(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy')FECHA_APERTURA_EXPEDIENTE\n" +
"FROM V3_TR_PARAPROCESALJL\n" +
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
       ArrayList<String[]> Array = new ArrayList<>();
        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE,COMENTARIOS\n" +
"FROM V3_TR_PARAPROCESALJL\n" +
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
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), " +
            "                   LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_PARAPROCESALJL" +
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

        // En Oracle usabas: EXPE_AÑO NOT IN PValidacion.AñoJuridico
        // Aquí queda SIN ese filtro, solo detecta "año apertura != año expediente"
        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), " +
            "                   LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_PARAPROCESALJL" +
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
    public ArrayList<String[]> Año_Expe_ParaprocesalNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES " +
            "FROM (" +
            "   SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE, " +
            "          CAST(YEAR(FECHA_APERTURA_EXPEDIENTE) AS VARCHAR) AS FECHA_APERTURA_ANIO, " +
            "          SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), " +
            "                   LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''))-3, 4) AS EXPE_ANIO " +
            "   FROM V3_TR_PARAPROCESALJL" +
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
            LOG.log(Level.SEVERE, "Error en Año_Expe_ParaprocesalNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 4) Fechas futuras (varias) - sin filtros
    // =========================================================
    public ArrayList<String[]> FECHA_APERTURA_EXPEDIENTE_FUT(Connection con) {
        return fechaFuturaParaprocesal("FECHA_APERTURA_EXPEDIENTE", "FECHA_APERTURA_EXPEDIENTE", con);
    }

    public ArrayList<String[]> FECHA_PRESENTA_SOLI_FUT(Connection con) {
        return fechaFuturaParaprocesal("FECHA_PRESENTA_SOLI", "FECHA_PRESENTA_SOLI", con);
    }

    public ArrayList<String[]> FECHA_ADMISION_SOLI_FUT(Connection con) {
        return fechaFuturaParaprocesal("FECHA_ADMISION_SOLI", "FECHA_ADMISION_SOLI", con);
    }

    public ArrayList<String[]> FECHA_CONCLUSION_EXPE_FUT(Connection con) {
        return fechaFuturaParaprocesal("FECHA_CONCLUSION_EXPE", "FECHA_CONCLUSION_EXPE", con);
    }

    private ArrayList<String[]> fechaFuturaParaprocesal(String campoFecha, String alias, Connection con) {
        ArrayList<String[]> out = new ArrayList<>();

        sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(" + campoFecha + ",'dd/MM/yyyy') AS " + alias + " " +
            "FROM V3_TR_PARAPROCESALJL " +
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
            LOG.log(Level.SEVERE, "Error en fechaFuturaParaprocesal(" + campoFecha + ")", ex);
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
            "FROM V3_TR_PARAPROCESALJL T " +
            "WHERE (T.CLAVE_ORGANO || REGEXP_REPLACE(T.EXPEDIENTE_CLAVE, '[^0-9]', '') ) IN (" +
            "   SELECT (CLAVE_ORGANO || EXP2 ) FROM (" +
            "       SELECT CLAVE_ORGANO,  REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS EXP2, COUNT(*) AS CUENTA " +
            "       FROM V3_TR_PARAPROCESALJL " +
            "       GROUP BY CLAVE_ORGANO,  REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') " +
            "   ) X WHERE X.CUENTA > 1" +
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
    // 6) Apertura < Presenta Solicitud (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_PresentacionNE(Connection con) {
        Array = new ArrayList<>();

        // En tu Oracle tenías: FECHA_APERTURA < FECHA_PRESENTA_SOLI
        // Eso es exactamente lo que validas (NE)
        sql =
            "SELECT ESTATUS_EXPEDIENTE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_PRESENTA_SOLI,'dd/MM/yyyy') AS FECHA_PRESENTA_SOLI " +
            "FROM V3_TR_PARAPROCESALJL " +
            "WHERE FECHA_APERTURA_EXPEDIENTE < FECHA_PRESENTA_SOLI " +
            "  AND FECHA_PRESENTA_SOLI <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_PRESENTA_SOLI")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_PresentacionNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 7) Admisión < Presenta Solicitud (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_PresentacionAdmiNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ESTATUS_EXPEDIENTE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_ADMISION_SOLI,'dd/MM/yyyy') AS FECHA_ADMISION_SOLI, " +
            "       FORMATDATETIME(FECHA_PRESENTA_SOLI,'dd/MM/yyyy') AS FECHA_PRESENTA_SOLI " +
            "FROM V3_TR_PARAPROCESALJL " +
            "WHERE FECHA_ADMISION_SOLI < FECHA_PRESENTA_SOLI " +
            "  AND FECHA_PRESENTA_SOLI <> DATE '1899-09-09' " +
            "  AND FECHA_ADMISION_SOLI <> DATE '1899-09-09'";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ADMISION_SOLI"),
                    rs.getString("FECHA_PRESENTA_SOLI")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_PresentacionAdmiNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 8) Admisión < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Admision_SoliNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ESTATUS_EXPEDIENTE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_ADMISION_SOLI,'dd/MM/yyyy') AS FECHA_ADMISION_SOLI " +
            "FROM V3_TR_PARAPROCESALJL " +
            "WHERE FECHA_ADMISION_SOLI <> DATE '1899-09-09' " +
            "  AND FECHA_ADMISION_SOLI < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_ADMISION_SOLI")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Admision_SoliNE", ex);
        }

        return Array;
    }

    // =========================================================
    // 9) Conclusión < Apertura (NE) (sin filtros)
    // =========================================================
    public ArrayList<String[]> Fecha_Conclusion_ExpeNE(Connection con) {
        Array = new ArrayList<>();

        sql =
            "SELECT ESTATUS_EXPEDIENTE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(FECHA_CONCLUSION_EXPE,'dd/MM/yyyy') AS FECHA_CONCLUSION_EXPE, " +
            "       COMENTARIOS " +
            "FROM V3_TR_PARAPROCESALJL " +
            "WHERE FECHA_CONCLUSION_EXPE <> DATE '1899-09-09' " +
            "  AND FECHA_CONCLUSION_EXPE < FECHA_APERTURA_EXPEDIENTE";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_CONCLUSION_EXPE"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Fecha_Conclusion_ExpeNE", ex);
        }

        return Array;
    }
}
