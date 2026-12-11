package mx.org.querys;

import Conexion.ConexionH2;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

public class V3QPref_credito {

    private static final Logger LOG = Logger.getLogger(V3QPref_credito.class.getName());
    private String sql;
    private ArrayList<String[]> Array;
    
    public ArrayList<String[]> Pref_credito_ValFechas(Connection con) {
        Array = new ArrayList<>();

        sql = "WITH DATOS AS (\n" +
"    SELECT\n" +
"        CLAVE_ORGANO,\n" +
"        EXPEDIENTE_CLAVE,\n" + 
"        CAST(FECHA_PRESENTACION AS DATE) AS FECHA_PRESENTACION,\n" +
"        CAST(FECHA_APERTURA_EXPEDIENTE AS DATE) AS FECHA_APERTURA_EXPEDIENTE,\n" +
"        CAST(FECHA_ADMISION AS DATE) AS FECHA_ADMISION,\n" +
"        CAST(FECHA_RESOLUCION AS DATE) AS FECHA_RESOLUCION\n" +
"    FROM V3_TR_PREF_CREDITOJL),\n" +
"FECHAS AS (\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_PRESENTACION (FECHA PRESENTACION DE LA SOLICITUD)' AS CAMPO, 1 AS ORDEN, FECHA_PRESENTACION AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_PRESENTACION IS NOT NULL\n" +
"      AND FECHA_PRESENTACION <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_APERTURA_EXPEDIENTE (FECHA APERTURA DEL EXPEDIENTE)' AS CAMPO, 2 AS ORDEN, FECHA_APERTURA_EXPEDIENTE AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_APERTURA_EXPEDIENTE IS NOT NULL\n" +
"      AND FECHA_APERTURA_EXPEDIENTE <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE, \n" +
"           'FECHA_ADMISION (FECHA DE ADMISION DE LA SOLICITUD)' AS CAMPO, 3 AS ORDEN, FECHA_ADMISION AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_ADMISION IS NOT NULL\n" +
"      AND FECHA_ADMISION <> DATE '1899-09-09'\n" +
"    UNION ALL\n" +
"    SELECT CLAVE_ORGANO, EXPEDIENTE_CLAVE,  \n" +
"           'FECHA_RESOLUCION (FECHA DE RESOLUCION)' AS CAMPO, 4 AS ORDEN, FECHA_RESOLUCION AS FECHA\n" +
"    FROM DATOS\n" +
"    WHERE FECHA_RESOLUCION IS NOT NULL\n" +
"      AND FECHA_RESOLUCION <> DATE '1899-09-09'\n" +
")\n" +
"SELECT\n" +
"    A.CLAVE_ORGANO,\n" +
"    A.EXPEDIENTE_CLAVE,\n" +
"    'V3_TR_PREF_CREDITOJL' AS TABLA,\n" +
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
            LOG.log(Level.SEVERE, "Error en Pref_credito_ValFechas", ex);
        }

        return Array;
    }
}
