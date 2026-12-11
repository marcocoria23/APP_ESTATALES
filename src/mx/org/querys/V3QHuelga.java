package mx.org.querys;

import Conexion.ConexionH2;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

public class V3QHuelga {
    
     private static final Logger LOG = Logger.getLogger(V3QHuelga.class.getName());

    private Connection getCon() throws SQLException {
        return ConexionH2.getConnection();
    }

    public ArrayList<String[]> Huelga_ValFechas(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();
        String sql = "WITH DATOS AS (\n" +
"    SELECT\n" +
"        CLAVE_ORGANO,\n" +
"        EXPEDIENTE_CLAVE,\n" +
"        CAST(FECHA_PRESENTA_PETIC AS DATE) AS FECHA_PRESENTA_PETIC,\n" +
"        CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) AS FECHA_APERTURA_EXPEDIENTE,\n" +
"        CAST(FECHA_EMPLAZAMIENTO AS DATE) AS FECHA_EMPLAZAMIENTO,\n" +
"        CAST(FECHA_AUDIENCIA AS DATE) AS FECHA_AUDIENCIA,\n" +
"        CAST(FECHA_ACTO_PROCESAL AS DATE) AS FECHA_ACTO_PROCESAL,\n" +
"        CAST(FECHA_RESOLU_EMPLAZ AS DATE) AS FECHA_RESOLU_EMPLAZ,\n" +
"        CAST(FECHA_ESTALLAM_HUELGA AS DATE) AS FECHA_ESTALLAM_HUELGA,\n" +
"        CAST(FECHA_LEVANT_HUELGA AS DATE) AS FECHA_LEVANT_HUELGA,\n" +
"        CAST(FECHA_RESOLU_HUELGA AS DATE) AS FECHA_RESOLU_HUELGA\n" +
"    FROM V3_TR_HUELGAJL),\n" +
"FECHAS AS (\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_PRESENTA_PETIC (FECHA PRESENTACION DE LA DEMANDA)' AS CAMPO, 1 AS ORDEN, FECHA_PRESENTA_PETIC AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_PRESENTA_PETIC IS NOT NULL\n" +
"      AND FECHA_PRESENTA_PETIC <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_APERTURA_EXPEDIENTE (FECHA APERTURA DEL EXPEDIENTE)' AS CAMPO, 2 AS ORDEN, FECHA_APERTURA_EXPEDIENTE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_APERTURA_EXPEDIENTE IS NOT NULL\n" +
"      AND FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_EMPLAZAMIENTO (FECHA DE EMPLAZAMIENTO)' AS CAMPO, 3 AS ORDEN, FECHA_EMPLAZAMIENTO AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_EMPLAZAMIENTO IS NOT NULL\n" +
"      AND FECHA_EMPLAZAMIENTO <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_AUDIENCIA (FECHA DE AUDIENCIA DE CONCILIACION)' AS CAMPO, 4 AS ORDEN, FECHA_AUDIENCIA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_AUDIENCIA IS NOT NULL\n" +
"      AND FECHA_AUDIENCIA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ACTO_PROCESAL (FECHA ULTIMO ACTO PROCESAL)' AS CAMPO, 5 AS ORDEN, FECHA_ACTO_PROCESAL AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ACTO_PROCESAL IS NOT NULL\n" +
"      AND FECHA_ACTO_PROCESAL <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_RESOLU_EMPLAZ (FECHA DICTO RESOLUCION EN FASE EMPLAZAMIENTO O PREHUELGA)' AS CAMPO, 6 AS ORDEN, FECHA_RESOLU_EMPLAZ AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_RESOLU_EMPLAZ IS NOT NULL\n" +
"      AND FECHA_RESOLU_EMPLAZ <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ESTALLAM_HUELGA (FECHA ESTALLAMIENTO A HUELGA)' AS CAMPO, 7 AS ORDEN, FECHA_ESTALLAM_HUELGA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ESTALLAM_HUELGA IS NOT NULL\n" +
"      AND FECHA_ESTALLAM_HUELGA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_LEVANT_HUELGA (FECHA DE LEVANTAMIENTO A HUELGA)' AS CAMPO, 8 AS ORDEN, FECHA_LEVANT_HUELGA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_LEVANT_HUELGA IS NOT NULL\n" +
"      AND FECHA_LEVANT_HUELGA <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_RESOLU_HUELGA (FECHA DE RESOLUCION EN FASE HUELGA)' AS CAMPO, 9 AS ORDEN, FECHA_RESOLU_HUELGA AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_RESOLU_HUELGA IS NOT NULL\n" +
"      AND FECHA_RESOLU_HUELGA <> DATE '1899-09-09'\n" +
")\n" +
"SELECT\n" +
"    A.CLAVE_ORGANO,\n" +
"    A.EXPEDIENTE_CLAVE,\n" +
"    'V3_TR_HUELGAJL' AS TABLA,\n" +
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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }
    
     public ArrayList<String[]> HuelgaFechaAperturaMenor2020(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();
        String sql =
            "SELECT \n" +
"    CLAVE_ORGANO,\n" +
"    EXPEDIENTE_CLAVE,\n" +
"    TO_CHAR(FECHA_APERTURA_EXPEDIENTE,'dd/MM/yyyy')FECHA_APERTURA_EXPEDIENTE\n" +
"FROM V3_TR_HUELGAJL\n" +
"WHERE FECHA_APERTURA_EXPEDIENTE <  '2020-01-01'\n" +
"  AND MOD(YEAR(FECHA_APERTURA_EXPEDIENTE), 100) <> 99\n";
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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }
    
     
     
       public ArrayList<String[]> FECHA_APERTURA_NI(Connection con) {
       ArrayList<String[]> Array = new ArrayList<>();
        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTE,COMENTARIOS\n" +
"FROM V3_TR_HUELGAJL\n" +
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
     
     
     public ArrayList<String[]> FECHA_ACTO_PROCESAL_NI(Connection con) {
         ArrayList<String[]> Array = new ArrayList<>();
        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_ACTO_PROCESAL,COMENTARIOS\n" +
"FROM V3_TR_HUELGAJL\n" +
"WHERE FECHA_ACTO_PROCESAL='1899-09-09'";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_ACTO_PROCESAL")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
     
       public ArrayList<String[]> FASE_SOLI_NI(Connection con) {
         ArrayList<String[]> Array = new ArrayList<>();
        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  DECODE(ESTATUS_EXPEDIENTE, 1, 'Solucionado' ) AS ESTATUS_EXPEDIENTE, NVL(DECODE(FASE_SOLI_EXPEDIENTE, 99, 'No identificado'),'Null') as FASE_SOLI_EXPEDIENTE, COMENTARIOS\n" +
"FROM V3_TR_HUELGAJL\n" +
"WHERE (FASE_SOLI_EXPEDIENTE = 99\n" +
"       OR FASE_SOLI_EXPEDIENTE IS NULL) AND ESTATUS_EXPEDIENTE=1";
        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
       
       
         public ArrayList<String[]> HuelgaFechaEstallamientoNullNI(Connection con) {
         ArrayList<String[]> Array = new ArrayList<>();
        String sql =
        "SELECT \n" +
        "CLAVE_ORGANO, \n" +
        "EXPEDIENTE_CLAVE, \n" +
        "DECODE(ESTATUS_EXPEDIENTE,1,'Solucionado') ESTATUS_EXPEDIENTE, \n" +
        "DECODE(FASE_SOLI_EXPEDIENTE,7,'Huelga') FASE_SOLI_EXPEDIENTE, \n" +
        "DECODE(ESTALLAMIENTO_HUELGA,'1','SI','2','NO') ESTALLAMIENTO_HUELGA, \n" +
        "TO_CHAR(FECHA_ESTALLAM_HUELGA,'DD/MM/YYYY') FECHA_ESTALLAM_HUELGA, \n" +
        "COMENTARIOS \n" +
        "FROM V3_TR_HUELGAJL \n" +
        "WHERE (FECHA_ESTALLAM_HUELGA IS NULL \n" +
        "OR CAST(FECHA_ESTALLAM_HUELGA AS DATE) = DATE '1899-09-09') \n" +
        "AND FASE_SOLI_EXPEDIENTE = 7 \n" +
        "AND ESTATUS_EXPEDIENTE = 1";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("COMENTARIOS")
                });
            }

        } catch (SQLException ex) {
            LOG.log(Level.SEVERE, "Error en Año_JudicialCampeche", ex);
        }

        return Array;
    }
    
    // ----------------------------------------------------------
    // 1) Año_JudicialCampeche  (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> Año_JudicialCampeche(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTES " +
            "FROM ( " +
            "  SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "         FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES, " +
            "         SUBSTRING(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy'), " +
            "                   LENGTH(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy')) - 3, 4) AS FECHA_APERTURA_EXPEDIENTE, " +
            "         (CAST(SUBSTRING(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy'), " +
            "                        LENGTH(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy')) - 3, 4) AS INT) + 1) AS FECHA_APERTURA_EXPEDIENTES1, " +
            "         SUBSTRING(TRIM( " +
            "             REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(EXPEDIENTE_CLAVE,'-',''),'I',''),'J',''),'L',''),'/',''),'ll',''),'II',''),'I ','')) " +
            "         ), LENGTH(TRIM(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(EXPEDIENTE_CLAVE,'-',''),'I',''),'J',''),'L',''),'/',''),'ll',''),'II',''),'I ',''))) - 3, 4) AS EXPE_ANIO " +
            "  FROM V3_TR_huelgajl " +
            ") X " +
            "WHERE X.FECHA_APERTURA_EXPEDIENTE <> X.EXPE_ANIO " +
            "  AND X.FECHA_APERTURA_EXPEDIENTES NOT BETWEEN " +
            "      '01/09/' || X.FECHA_APERTURA_EXPEDIENTE " +
            "      AND '01/08/' || CAST(X.FECHA_APERTURA_EXPEDIENTES1 AS VARCHAR)";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 2) Año_DIF_Campeche (SIN filtros)
    //    Nota: quitamos PValidacion.AñoJuridico
    // ----------------------------------------------------------
    public ArrayList<String[]> Año_DIF_Campeche(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTES " +
            "FROM ( " +
            "  SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "         FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES, " +
            "         SUBSTRING(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy'), " +
            "                   LENGTH(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy')) - 3, 4) AS FECHA_APERTURA_EXPEDIENTE, " +
            "         SUBSTRING(TRIM( " +
            "             REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(EXPEDIENTE_CLAVE,'-',''),'I',''),'J',''),'L',''),'/',''),'ll',''),'II',''),'I ','')) " +
            "         ), LENGTH(TRIM(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(EXPEDIENTE_CLAVE,'-',''),'I',''),'J',''),'L',''),'/',''),'ll',''),'II',''),'I ',''))) - 3, 4) AS EXPE_ANIO " +
            "  FROM V3_TR_huelgajl " +
            ") X " +
            "WHERE X.FECHA_APERTURA_EXPEDIENTE <> X.EXPE_ANIO";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 3) Año_Expe_HuelgaNE (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> Año_Expe_HuelgaNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, FECHA_APERTURA_EXPEDIENTES " +
            "FROM ( " +
            "  SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "         FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTES, " +
            "         SUBSTRING(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy'), " +
            "                   LENGTH(FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd-MM-yyyy')) - 3, 4) AS FECHA_APERTURA_EXPEDIENTE, " +
            "         SUBSTRING(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', ''), " +
            "                   LENGTH(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '')) - 3, 4) AS EXPE_ANIO " +
            "  FROM V3_TR_huelgajl " +
            ") X " +
            "WHERE X.FECHA_APERTURA_EXPEDIENTE <> X.EXPE_ANIO " +
            "  AND X.EXPE_ANIO NOT IN ('2021','2022','2023','2020','2024','2025')";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 4) FECHAS FUTURAS (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> FECHA_APERTURA_EXPEDIENTE_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_APERTURA_EXPEDIENTE > CURRENT_DATE " +
            "  AND FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_APERTURA_EXPEDIENTE")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_PRESENTA_PETIC_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_PRESENTA_PETIC AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_PRESENTA_PETIC " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_PRESENTA_PETIC > CURRENT_DATE " +
            "  AND FECHA_PRESENTA_PETIC <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_PRESENTA_PETIC")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_EMPLAZAMIENTO_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_EMPLAZAMIENTO AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_EMPLAZAMIENTO " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_EMPLAZAMIENTO > CURRENT_DATE " +
            "  AND FECHA_EMPLAZAMIENTO <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_EMPLAZAMIENTO")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_AUDIENCIA_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_AUDIENCIA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_AUDIENCIA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_AUDIENCIA > CURRENT_DATE " +
            "  AND FECHA_AUDIENCIA <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_AUDIENCIA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_ACTO_PROCESAL_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_ACTO_PROCESAL AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_ACTO_PROCESAL " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_ACTO_PROCESAL > CURRENT_DATE " +
            "  AND FECHA_ACTO_PROCESAL <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_ACTO_PROCESAL")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_RESOLU_EMPLAZ_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_EMPLAZ AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_EMPLAZ " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_RESOLU_EMPLAZ > CURRENT_DATE " +
            "  AND FECHA_RESOLU_EMPLAZ <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_RESOLU_EMPLAZ")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_RESOLU_HUELGA_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_RESOLU_HUELGA > CURRENT_DATE " +
            "  AND FECHA_RESOLU_HUELGA <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_RESOLU_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_ESTALLAM_HUELGA_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_ESTALLAM_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_ESTALLAM_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_ESTALLAM_HUELGA > CURRENT_DATE " +
            "  AND FECHA_ESTALLAM_HUELGA <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_ESTALLAM_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> FECHA_LEVANT_HUELGA_FUT(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  " +
            "       FORMATDATETIME(CAST(FECHA_LEVANT_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_LEVANT_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_LEVANT_HUELGA > CURRENT_DATE " +
            "  AND FECHA_LEVANT_HUELGA <> DATE '1899-09-09'";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    //NOTA:MODIFICAR CLASE PRINCIPAL
                    rs.getString("FECHA_LEVANT_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 5) Duplicidad_expediente (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> Duplicidad_expediente(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE CLAVE_ORGANO || CAST(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS BIGINT)  IN ( " +
            "  SELECT CLAVE_ORGANO || EXPEDIENTE_CLAVE2  " +
            "  FROM ( " +
            "    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE2,  COUNT(*) AS CUENTA " +
            "    FROM ( " +
            "      SELECT CLAVE_ORGANO, " +
            "             CAST(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS BIGINT) AS EXPEDIENTE_CLAVE2 " +
            "      FROM V3_TR_HUELGAJL " +
            "    ) T " +
            "    GROUP BY CLAVE_ORGANO, EXPEDIENTE_CLAVE2 " +
            "  ) X " +
            "  WHERE CUENTA > 1 " +
            ") " +
            "ORDER BY CLAVE_ORGANO, CAST(REGEXP_REPLACE(EXPEDIENTE_CLAVE, '[^0-9]', '') AS BIGINT)";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 6) Fecha_PresentacionNE (apertura < presenta_petic) SIN filtros
    // ----------------------------------------------------------
    public ArrayList<String[]> Fecha_PresentacionNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_PRESENTA_PETIC AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_PRESENTA_PETIC " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_PRESENTA_PETIC <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) < CAST(FECHA_PRESENTA_PETIC AS DATE)";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_PRESENTA_PETIC")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 7) Validaciones de fechas (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> Fecha_EmplazamientoNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_EMPLAZAMIENTO AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_EMPLAZAMIENTO " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_EMPLAZAMIENTO <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_EMPLAZAMIENTO AS DATE) < CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_EMPLAZAMIENTO")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_AudienciaNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_AUDIENCIA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_AUDIENCIA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_AUDIENCIA <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_AUDIENCIA AS DATE) <= CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_AUDIENCIA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Acto_ProcesalNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_ACTO_PROCESAL AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_ACTO_PROCESAL " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_ACTO_PROCESAL <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_ACTO_PROCESAL AS DATE) < CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Resolu_EmplazNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_EMPLAZ AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_EMPLAZ " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_RESOLU_EMPLAZ <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_RESOLU_EMPLAZ AS DATE) < CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_RESOLU_EMPLAZ")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Resolu_HuelgaNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_RESOLU_HUELGA <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_RESOLU_HUELGA AS DATE) < CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_RESOLU_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Estallam_HuelgaNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_ESTALLAM_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_ESTALLAM_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_ESTALLAM_HUELGA <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_ESTALLAM_HUELGA AS DATE) <= CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_ESTALLAM_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Levant_HuelgaNE(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT ENTIDAD_CLAVE, CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       FORMATDATETIME(CAST(FECHA_LEVANT_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_LEVANT_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE FECHA_LEVANT_HUELGA <> DATE '1899-09-09' " +
            "  AND CAST(FECHA_LEVANT_HUELGA AS DATE) <= CAST(FECHA_APERTURA_EXPEDIENTE AS DATE)";

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_APERTURA_EXPEDIENTE"),
                    rs.getString("FECHA_LEVANT_HUELGA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 8) Audiencias vs Huelga (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> Fecha_Aud_Presentacion(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(P.FECHA_AUDIEN_CELEBRADA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(CAST(S.FECHA_PRESENTA_PETIC AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_PRESENTA_PETIC, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_HUELGAJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 4 " +
            "  AND P.FECHA_AUDIEN_CELEBRADA <> DATE '1899-09-09' " +
            "  AND S.FECHA_PRESENTA_PETIC <> DATE '1899-09-09' " +
            "  AND CAST(P.FECHA_AUDIEN_CELEBRADA AS DATE) < CAST(S.FECHA_PRESENTA_PETIC AS DATE)";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("FECHA_AUDIEN_CELEBRADA"),
                    rs.getString("FECHA_PRESENTA_PETIC"),
                    rs.getString("ID_AUDIENCIA")
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> Fecha_Aud_Apertura(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT S.ENTIDAD_CLAVE, P.CLAVE_ORGANO, P.EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(P.FECHA_AUDIEN_CELEBRADA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_AUDIEN_CELEBRADA, " +
            "       FORMATDATETIME(CAST(S.FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE, " +
            "       P.ID_AUDIENCIA " +
            "FROM V3_TR_AUDIENCIASJL P " +
            "JOIN V3_TR_HUELGAJL S " +
            "  ON P.CLAVE_ORGANO = S.CLAVE_ORGANO " +
            " AND P.EXPEDIENTE_CLAVE = S.EXPEDIENTE_CLAVE " +
            "WHERE P.TIPO_PROCED = 4 " +
            "  AND P.FECHA_AUDIEN_CELEBRADA <> DATE '1899-09-09' " +
            "  AND S.FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09' " +
            "  AND CAST(P.FECHA_AUDIEN_CELEBRADA AS DATE) < CAST(S.FECHA_APERTURA_EXPEDIENTE AS DATE)";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 9) Reglas de consistencia por fase (Huelga / Emplaz / Prehuelga) SIN filtros
    // ----------------------------------------------------------
    public ArrayList<String[]> Huelga(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       CASE WHEN ESTATUS_EXPEDIENTE = 1 THEN 'Solucionado' ELSE CAST(ESTATUS_EXPEDIENTE AS VARCHAR) END AS ESTATUS_EXPEDIENTE, " +
            "       CASE WHEN FASE_SOLI_EXPEDIENTE = 7 THEN 'Huelga' ELSE CAST(FASE_SOLI_EXPEDIENTE AS VARCHAR) END AS FASE_SOLI_EXPEDIENTE, " +
            "       CASE WHEN EMPLAZAMIENTO_HUELGA = 1 THEN 'SI' WHEN EMPLAZAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(EMPLAZAMIENTO_HUELGA AS VARCHAR) END AS EMPLAZAMIENTO_HUELGA, " +
            "       CASE WHEN PREHUELGA = 1 THEN 'SI' WHEN PREHUELGA = 2 THEN 'NO' ELSE CAST(PREHUELGA AS VARCHAR) END AS PREHUELGA, " +
            "       CASE WHEN ESTALLAMIENTO_HUELGA = 1 THEN 'SI' WHEN ESTALLAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(ESTALLAMIENTO_HUELGA AS VARCHAR) END AS ESTALLAMIENTO_HUELGA, " +
            "       FORMATDATETIME(CAST(FECHA_ESTALLAM_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_ESTALLAM_HUELGA, " +
            "       FORMATDATETIME(CAST(FECHA_EMPLAZAMIENTO AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_EMPLAZAMIENTO, " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_HUELGA, " +
            "       FORMATDATETIME(CAST(FECHA_LEVANT_HUELGA AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_LEVANT_HUELGA " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE (FASE_SOLI_EXPEDIENTE = 7 AND ESTATUS_EXPEDIENTE = 1) " +
            "  AND ( " +
            "        EMPLAZAMIENTO_HUELGA <> 1 OR PREHUELGA <> 1 OR ESTALLAMIENTO_HUELGA <> 1 " +
            "        OR FECHA_RESOLU_HUELGA IS NULL OR FECHA_ESTALLAM_HUELGA IS NULL OR FECHA_LEVANT_HUELGA IS NULL " +
            "        OR FECHA_RESOLU_HUELGA = DATE '1899-09-09' " +
            "        OR FECHA_ESTALLAM_HUELGA = DATE '1899-09-09' " +
            "        OR FECHA_LEVANT_HUELGA = DATE '1899-09-09' " +
            "      )";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE"),
                    rs.getString("EMPLAZAMIENTO_HUELGA"),
                    rs.getString("PREHUELGA"),
                    rs.getString("ESTALLAMIENTO_HUELGA"),
                    rs.getString("FECHA_ESTALLAM_HUELGA"),
                    rs.getString("FECHA_EMPLAZAMIENTO"),
                    rs.getString("FECHA_RESOLU_HUELGA"),
                    rs.getString("FECHA_LEVANT_HUELGA"),
                    //NOTA: MODIFICAR CLASE PRINCIPAL
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> EMPLAZAMIENTO_HUELGA(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       CASE WHEN ESTATUS_EXPEDIENTE = 1 THEN 'Solucionado' ELSE CAST(ESTATUS_EXPEDIENTE AS VARCHAR) END AS ESTATUS_EXPEDIENTE, " +
            "       CASE WHEN FASE_SOLI_EXPEDIENTE = 5 THEN 'Emplazamiento a huelga' ELSE CAST(FASE_SOLI_EXPEDIENTE AS VARCHAR) END AS FASE_SOLI_EXPEDIENTE, " +
            "       CASE WHEN EMPLAZAMIENTO_HUELGA = 1 THEN 'SI' WHEN EMPLAZAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(EMPLAZAMIENTO_HUELGA AS VARCHAR) END AS EMPLAZAMIENTO_HUELGA, " +
            "       CASE WHEN PREHUELGA = 1 THEN 'SI' WHEN PREHUELGA = 2 THEN 'NO' ELSE CAST(PREHUELGA AS VARCHAR) END AS PREHUELGA, " +
            "       CASE WHEN ESTALLAMIENTO_HUELGA = 1 THEN 'SI' WHEN ESTALLAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(ESTALLAMIENTO_HUELGA AS VARCHAR) END AS ESTALLAMIENTO_HUELGA, " +
            "       FORMATDATETIME(CAST(FECHA_EMPLAZAMIENTO AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_EMPLAZAMIENTO, " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_EMPLAZ AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_EMPLAZ " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE (FASE_SOLI_EXPEDIENTE = 5 AND ESTATUS_EXPEDIENTE = 1) " +
            "  AND (ESTALLAMIENTO_HUELGA <> 2 OR PREHUELGA <> 2)";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE"),
                    rs.getString("EMPLAZAMIENTO_HUELGA"),
                    rs.getString("PREHUELGA"),
                    rs.getString("ESTALLAMIENTO_HUELGA"),
                    rs.getString("FECHA_EMPLAZAMIENTO"),
                    rs.getString("FECHA_RESOLU_EMPLAZ"),
                    //NOTA: MODIFICAR CLASE PRINCIPAL
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    public ArrayList<String[]> PREHUELGA(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       CASE WHEN ESTATUS_EXPEDIENTE = 1 THEN 'Solucionado' ELSE CAST(ESTATUS_EXPEDIENTE AS VARCHAR) END AS ESTATUS_EXPEDIENTE, " +
            "       CASE WHEN FASE_SOLI_EXPEDIENTE = 6 THEN 'Prehuelga' ELSE CAST(FASE_SOLI_EXPEDIENTE AS VARCHAR) END AS FASE_SOLI_EXPEDIENTE, " +
            "       CASE WHEN EMPLAZAMIENTO_HUELGA = 1 THEN 'SI' WHEN EMPLAZAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(EMPLAZAMIENTO_HUELGA AS VARCHAR) END AS EMPLAZAMIENTO_HUELGA, " +
            "       CASE WHEN PREHUELGA = 1 THEN 'SI' WHEN PREHUELGA = 2 THEN 'NO' ELSE CAST(PREHUELGA AS VARCHAR) END AS PREHUELGA, " +
            "       CASE WHEN ESTALLAMIENTO_HUELGA = 1 THEN 'SI' WHEN ESTALLAMIENTO_HUELGA = 2 THEN 'NO' ELSE CAST(ESTALLAMIENTO_HUELGA AS VARCHAR) END AS ESTALLAMIENTO_HUELGA, " +
            "       FORMATDATETIME(CAST(FECHA_EMPLAZAMIENTO AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_EMPLAZAMIENTO, " +
            "       FORMATDATETIME(CAST(FECHA_RESOLU_EMPLAZ AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_RESOLU_EMPLAZ " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE (FASE_SOLI_EXPEDIENTE = 6 AND ESTATUS_EXPEDIENTE = 1) " +
            "  AND (ESTALLAMIENTO_HUELGA <> 2 OR PREHUELGA <> 1 OR EMPLAZAMIENTO_HUELGA <> 1)";

        System.out.println(sql);

        try (
             PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                Array.add(new String[]{
                    rs.getString("CLAVE_ORGANO"),
                    rs.getString("EXPEDIENTE_CLAVE"),
                    rs.getString("ESTATUS_EXPEDIENTE"),
                    rs.getString("FASE_SOLI_EXPEDIENTE"),
                    rs.getString("EMPLAZAMIENTO_HUELGA"),
                    rs.getString("PREHUELGA"),
                    rs.getString("ESTALLAMIENTO_HUELGA"),
                    rs.getString("FECHA_EMPLAZAMIENTO"),
                    rs.getString("FECHA_RESOLU_EMPLAZ"),
                    //NOTA: MODIFICAR CLASE PRINCIPAL
                });
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }

    // ----------------------------------------------------------
    // 10) SinMotivo_Conflicto (SIN filtros)
    // ----------------------------------------------------------
    public ArrayList<String[]> SinMotivo_Conflicto(Connection con) {
        ArrayList<String[]> Array = new ArrayList<>();

        String sql =
            "SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, " +
            "       FORMATDATETIME(CAST(FECHA_APERTURA_EXPEDIENTE AS TIMESTAMP), 'dd/MM/yyyy') AS FECHA_APERTURA_EXPEDIENTE " +
            "FROM V3_TR_HUELGAJL " +
            "WHERE firma_contrato = 2 " +
            "  AND revision_contrato = 2 " +
            "  AND incumplim_contrato = 2 " +
            "  AND revision_salario = 2 " +
            "  AND reparto_utilidades = 2 " +
            "  AND apoyo_otra_huelga = 2 " +
            "  AND desequilibrio_fac_prod = 2 " +
            "  AND otro_motivo = 2";

        System.out.println(sql);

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

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return Array;
    }
}
