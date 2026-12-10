
package Exportar_Valida;

import Conexion.ConexionH2;

import java.awt.Component;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.text.DateFormatSymbols;
import java.text.SimpleDateFormat;
import java.util.Locale;
import javax.swing.JFileChooser;
import javax.swing.JOptionPane;
import javax.swing.SwingUtilities;

public class ExportadorTablasH2 {

    private static final String[] TABLAS = {
        "V3_TR_AUDIENCIASJL",
        "V3_TR_COLECTIVOJL",
        "V3_TR_COLECT_ECONOMJL",
        "V3_TR_CONTROL_EXPEDIENTEJL",
        "V3_TR_EJECUCIONJL",
        "V3_TR_HUELGAJL",
        "V3_TR_INDIVIDUALJL",
        "V3_TR_ORDINARIOJL",
        "V3_TR_PARAPROCESALJL",
        "V3_TR_PART_ACT_COLECTIVOJL",
        "V3_TR_PART_ACT_COLECT_ECONOMJL",
        "V3_TR_PART_ACT_HUELGAJL",
        "V3_TR_PART_ACT_INDIVIDUALJL",
        "V3_TR_PART_ACT_ORDINARIOJL",
        "V3_TR_PART_DEM_COLECTIVOJL",
        "V3_TR_PART_DEM_COLECT_ECONOMJL",
        "V3_TR_PART_DEM_HUELGAJL",
        "V3_TR_PART_DEM_INDIVIDUALJL",
        "V3_TR_PART_DEM_ORDINARIOJL",
        "V3_TR_PREF_CREDITOJL",
        "V3_TR_TERCERIASJL"
    };

    public static void main(String[] args) {

        SwingUtilities.invokeLater(() -> {
            exportarTodasLasTablas(null);
        });
    }

    public static void exportarTodasLasTablas(Component parent) {

        // =========================================
        // SELECCIONAR CARPETA DE DESTINO
        // =========================================

        JFileChooser selector = new JFileChooser();

        selector.setDialogTitle(
            "Selecciona la carpeta donde guardar los CSV"
        );

        selector.setFileSelectionMode(
            JFileChooser.DIRECTORIES_ONLY
        );

        selector.setAcceptAllFileFilterUsed(false);

        int resultado = selector.showSaveDialog(parent);

        if (resultado != JFileChooser.APPROVE_OPTION) {
            return;
        }

        File carpetaDestino = selector.getSelectedFile();

        // =========================================
        // EXPORTACIÓN EN SEGUNDO PLANO
        // =========================================

        Thread hilo = new Thread(() -> {

            long totalRegistros = 0;
            int tablasCorrectas = 0;
            int tablasConError = 0;

            long inicio = System.currentTimeMillis();

            try (Connection conexion = ConexionH2.getConnection()) {

                conexion.setReadOnly(true);
                conexion.setAutoCommit(false);

                for (String tabla : TABLAS) {

                    File archivo = new File(
                        carpetaDestino,
                        tabla + ".csv"
                    );

                    try {

                        long registros = exportarTabla(
                            conexion,
                            tabla,
                            archivo
                        );

                        totalRegistros += registros;
                        tablasCorrectas++;

                        System.out.println(
                            tabla + ": " + registros
                            + " registros exportados."
                        );

                    } catch (SQLException | IOException e) {

                        tablasConError++;

                        System.err.println(
                            "Error exportando " + tabla
                            + ": " + e.getMessage()
                        );
                    }
                }

                conexion.rollback();

            } catch (SQLException e) {

                mostrarMensaje(
                    parent,
                    "Error de conexión: " + e.getMessage(),
                    JOptionPane.ERROR_MESSAGE
                );

                return;
            }

            long segundos =
                (System.currentTimeMillis() - inicio) / 1000;

            String resumen =
                "Exportación finalizada.\n\n"
                + "Tablas exportadas: " + tablasCorrectas
                + "\nTablas con error: " + tablasConError
                + "\nTotal de registros: " + totalRegistros
                + "\nTiempo: " + segundos + " segundos"
                + "\n\nCarpeta:\n"
                + carpetaDestino.getAbsolutePath();

            mostrarMensaje(
                parent,
                resumen,
                tablasConError == 0
                    ? JOptionPane.INFORMATION_MESSAGE
                    : JOptionPane.WARNING_MESSAGE
            );

        }, "Exportador-CSV-H2");

        hilo.start();
    }

    // =========================================
    // EXPORTAR UNA TABLA A CSV
    // =========================================

    private static long exportarTabla(
            Connection conexion,
            String tabla,
            File archivo
    ) throws SQLException, IOException {

        long contador = 0;

        String sql = "SELECT * FROM " + tabla;

        // =========================================
        // FORMATO DE FECHA
        // Ejemplo: 18/04/2022 12:00:00 a. m.
        // =========================================

        SimpleDateFormat formatoFecha =
                new SimpleDateFormat(
                    "dd/MM/yyyy",
                    new Locale("es", "MX")
                );

        DateFormatSymbols simbolos =
                formatoFecha.getDateFormatSymbols();

        simbolos.setAmPmStrings(
            new String[]{"a. m.", "p. m."}
        );

        formatoFecha.setDateFormatSymbols(simbolos);

        try (
            Statement statement = conexion.createStatement(
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY
            )
        ) {

            statement.setFetchSize(1000);

            try (
                ResultSet rs = statement.executeQuery(sql);
                BufferedWriter writer = Files.newBufferedWriter(
                    archivo.toPath(),
                    StandardCharsets.UTF_8
                )
            ) {

                // BOM UTF-8 para Excel
                writer.write('\uFEFF');

                ResultSetMetaData metadata = rs.getMetaData();

                int columnas = metadata.getColumnCount();

                // =========================================
                // ENCABEZADOS CSV
                // =========================================

                for (int i = 1; i <= columnas; i++) {

                    if (i > 1) {
                        writer.write(",");
                    }

                    writer.write(
                        escaparCSV(
                            metadata.getColumnLabel(i)
                        )
                    );
                }

                writer.newLine();

                // =========================================
                // EXPORTAR REGISTROS
                // =========================================

                while (rs.next()) {

                    for (int i = 1; i <= columnas; i++) {

                        if (i > 1) {
                            writer.write(",");
                        }

                        String valor;

                        int tipoColumna =
                                metadata.getColumnType(i);

                        // =================================
                        // IDENTIFICAR COLUMNAS DE FECHA
                        // =================================

                        if (tipoColumna == Types.DATE
                                || tipoColumna == Types.TIMESTAMP
                                || tipoColumna ==
                                   Types.TIMESTAMP_WITH_TIMEZONE) {

                            java.sql.Timestamp fecha =
                                    rs.getTimestamp(i);

                            if (fecha != null) {

                                valor = formatoFecha.format(fecha);

                            } else {

                                valor = "";
                            }

                        } else {

                            // Columnas normales
                            valor = rs.getString(i);
                        }

                        // =================================
                        // ESCRIBIR VALOR EN CSV
                        // =================================

                        writer.write(
                            escaparCSV(valor)
                        );
                    }

                    writer.newLine();

                    contador++;

                    // Mostrar progreso cada 10,000 registros
                    if (contador % 10000 == 0) {

                        System.out.println(
                            tabla + ": " + contador
                            + " registros procesados."
                        );
                    }
                }
            }
        }

        return contador;
    }

    // =========================================
    // ESCAPAR VALORES CSV
    // =========================================

    private static String escaparCSV(String valor) {

        if (valor == null) {
            return "";
        }

        return "\""
            + valor.replace("\"", "\"\"")
            + "\"";
    }

    // =========================================
    // MOSTRAR MENSAJES
    // =========================================

    private static void mostrarMensaje(
            Component parent,
            String mensaje,
            int tipo
    ) {

        SwingUtilities.invokeLater(() -> {

            JOptionPane.showMessageDialog(
                parent,
                mensaje,
                "Exportador H2 a CSV",
                tipo
            );
        });
    }
}
