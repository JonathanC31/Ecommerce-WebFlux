package com.ecommerce.webflux.usecase.agente;

import com.ecommerce.webflux.model.agente.MensajeHistorial;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.producto.Producto;

import java.math.BigDecimal;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.text.Normalizer;
import java.time.DayOfWeek;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Enrutador determinista de respuestas rápidas (0 tokens de IA).
 * Resuelve saludos, solicitud de menú/carta, horarios, ubicación, medios de pago/Nequi,
 * estado de pedido reciente y preguntas fuera del dominio del restaurante sin invocar a Gemini.
 */
public final class EnrutadorRespuestasRapidas {

    private static final ZoneId BOGOTA_ZONE = ZoneId.of("America/Bogota");
    private static final String DIRECCION_OFICIAL = "Calle 5 #4-07 Centro, Algeciras, Huila";
    private static final String TELEFONO_OFICIAL = "313 811 7136";
    private static final String NEQUI_OFICIAL = "320 334 5261";

    private static final Pattern PATRON_INTENCION_PEDIDO_O_PLATO = Pattern.compile(
            "\\b(quiero|quisiera|dame|deme|regalame|mandame|enviame|pedir|ordenar|llevar|encargar|"
                    + "agrega|anade|confirmo|confirmar|cancelar|cambiar|modificar|"
                    + "valencian[oa]|todas las carnes|paisa|paiza|camaron|camarones|chop\\s*suey|"
                    + "spaguet\\w*|espaguet\\w*|tortilla|broaster|brostead|costilla|costillas|"
                    + "pollo\\s+asado|pollo\\s+frito|bandejas?|cuartos?|medias?|cajas?|"
                    + "porcion|porciones|billete|vueltas|barrio|esquina|piso|apartamento)\\b"
    );

    private static final Pattern PATRON_FUERA_DE_DOMINIO = Pattern.compile(
            "\\b(clima|llover|lluvia|temperatura|pronostico|chiste|futbol|partido|presidente|"
                    + "politica|elecciones|programar|python|javascript|codigo|tarea|matematicas|"
                    + "ecuacion|capital de|quien gano|horoscopo|noticias|traduce|traducir|poema|cancion|bitcoin|dolar)\\b"
    );

    private static final Pattern PATRON_SOLICITUD_MENU = Pattern.compile(
            "\\b(menu|carta|catalogo|que hay en el menu|que tienen hoy|que venden|lista de precios|ver los platos|envia el menu|enviame el menu|mandame el menu|comparteme el menu|pasame el menu)\\b"
    );

    private static final Pattern PATRON_AFIRMACION_CORTA = Pattern.compile(
            "^(si|sii+|claro|claro que si|dale|porfa|por favor|bueno|listo|ok|okay|envialo|mandalo|compartelo)(\\s+(porfa|por favor|gracias))*$"
    );

    private static final Pattern PATRON_ESTADO_PEDIDO = Pattern.compile(
            "\\b(como va mi pedido|estado de mi pedido|mi domicilio|ya salio mi pedido|cuanto demora mi pedido|donde viene mi pedido)\\b"
    );

    private static final Pattern PATRON_UBICACION = Pattern.compile(
            "\\b(donde estan ubicados|donde quedan|cual es la direccion|ubicacion|direccion del restaurante|donde queda el restaurante)\\b"
    );

    private static final Pattern PATRON_PAGOS_O_DOMICILIO = Pattern.compile(
            "\\b(nequi|daviplata|medios de pago|formas de pago|metodos de pago|como puedo pagar|reciben transferencia|reciben tarjeta|cuanto vale el domicilio|cobran domicilio|costo del domicilio|valor del domicilio|precio del domicilio)\\b"
    );

    private static final Pattern PATRON_HORARIO_SOLO = Pattern.compile(
            "\\b(horario|horarios|a que hora abren|a que hora cierran|hasta que hora atienden|hasta que hora hay domicilios|abren hoy|abren los domingos|abren festivos)\\b"
    );

    private static final Pattern PATRON_SALUDO_O_SERVICIO = Pattern.compile(
            "^(hola+|buenas+|buenos dias|buenas tardes|buenas noches|saludos|ey|hola\\s+buenos dias|hola\\s+buenas tardes|hola\\s+buenas noches|hola\\s+buenas)"
                    + "(\\s+(tienen servicio|hay servicio|estan abiertos|estan atendiendo|trabajan hoy|hay domicilios|como estan))?$"
                    + "|^(tienen servicio|hay servicio|estan abiertos|estan atendiendo|hay domicilios hoy)$"
    );

    private EnrutadorRespuestasRapidas() {
    }

    public static Optional<String> intentarResolverSinIa(
            String mensajeRaw,
            String nombrePerfil,
            List<Producto> menuDisponible,
            List<Pedido> pedidosRecientes,
            List<MensajeHistorial> historial
    ) {
        return intentarResolverSinIa(
                mensajeRaw,
                nombrePerfil,
                menuDisponible,
                pedidosRecientes,
                historial,
                ZonedDateTime.now(BOGOTA_ZONE)
        );
    }

    static Optional<String> intentarResolverSinIa(
            String mensajeRaw,
            String nombrePerfil,
            List<Producto> menuDisponible,
            List<Pedido> pedidosRecientes,
            List<MensajeHistorial> historial,
            ZonedDateTime ahoraColombia
    ) {
        if (mensajeRaw == null || mensajeRaw.isBlank()) {
            return Optional.empty();
        }

        String norm = normalizar(mensajeRaw);
        String cliente = limpiarNombre(nombrePerfil);

        // 1. Preguntas claramente ajenas al restaurante (clima, chistes, tareas, etc.)
        if (PATRON_FUERA_DE_DOMINIO.matcher(norm).find()
                && !PATRON_INTENCION_PEDIDO_O_PLATO.matcher(norm).find()
                && !norm.contains("menu") && !norm.contains("arroz") && !norm.contains("domicilio")) {
            return Optional.of("¡Hola, " + cliente + "! Soy el asistente exclusivo de domicilios de *Restaurante Chino Chow Yinn* 🥡, "
                    + "por lo que solo puedo ayudarte con nuestro menú, horarios y pedidos. ¿Te gustaría ver nuestra carta de hoy?");
        }

        // 2. Si el cliente ya menciona platos específicos, cantidades, dirección o intención de compra -> pasa a Gemini
        if (PATRON_INTENCION_PEDIDO_O_PLATO.matcher(norm).find()) {
            return Optional.empty();
        }

        // 3. Solicitud explícita del menú o respuesta afirmativa corta tras ofrecer el menú
        if (PATRON_SOLICITUD_MENU.matcher(norm).find()
                || (PATRON_AFIRMACION_CORTA.matcher(norm).matches() && ultimoMensajeOfrecioMenu(historial))) {
            return Optional.of(construirPlantillaMenuWhatsApp(cliente, menuDisponible));
        }

        // 4. Consulta por estado del pedido actual
        if (PATRON_ESTADO_PEDIDO.matcher(norm).find()) {
            return Optional.of(construirRespuestaEstadoPedido(cliente, pedidosRecientes));
        }

        // 5. Consulta de ubicación / dirección + horario
        if (PATRON_UBICACION.matcher(norm).find()) {
            return Optional.of("¡Hola, " + cliente + "! 📍 Estamos ubicados en *" + DIRECCION_OFICIAL + "*.\n\n"
                    + "🕒 *Horarios de atención:*\n"
                    + "• Lunes a Viernes: 10:00 a. m. – 6:00 p. m.\n"
                    + "• Sábados, Domingos y Festivos: 9:00 a. m. – 10:00 p. m. *(domicilios hasta las 9:00 p. m.)*\n"
                    + "📞 Línea de domicilios: *" + TELEFONO_OFICIAL + "* (¡El domicilio es *GRATIS*! 🛵)\n\n"
                    + "¿Te comparto nuestro menú para ordenar?");
        }

        // 6. Consulta de medios de pago / Nequi / costo de domicilio
        if (PATRON_PAGOS_O_DOMICILIO.matcher(norm).find()) {
            return Optional.of("¡Claro que sí, " + cliente + "! Te cuento sobre nuestros pagos y envíos:\n\n"
                    + "🛵 *Domicilio:* ¡Totalmente *GRATIS*! (No cobramos recargo ni IVA adicional).\n"
                    + "💳 *Medios de pago:*\n"
                    + "• *Efectivo contraentrega* (nos dices con cuánto pagas para llevarte las vueltas exactas).\n"
                    + "• *Nequi:* al número *" + NEQUI_OFICIAL + "* (puedes enviarnos el comprobante por este chat o mostrarlo al recibir).\n"
                    + "• *Daviplata / Transferencia.*\n"
                    + "_(No manejamos pagos con tarjeta ni enlaces externos)._\n\n"
                    + "¿Te gustaría ver el menú o hacer tu pedido?");
        }

        // 7. Consulta específica de horarios
        if (PATRON_HORARIO_SOLO.matcher(norm).find()) {
            return Optional.of(construirRespuestaSaludoYHorario(cliente, ahoraColombia, true));
        }

        // 8. Saludo inicial corto o "¿tienen servicio?"
        if (norm.length() <= 60 && PATRON_SALUDO_O_SERVICIO.matcher(norm).matches()) {
            return Optional.of(construirRespuestaSaludoYHorario(cliente, ahoraColombia, false));
        }

        return Optional.empty();
    }

    public static String construirPlantillaMenuWhatsApp(String nombrePerfil, List<Producto> menuDisponible) {
        String cliente = limpiarNombre(nombrePerfil);
        if (menuDisponible == null || menuDisponible.isEmpty()) {
            return "¡Hola, " + cliente + "! En este momento estamos actualizando los platos disponibles del día. "
                    + "Por favor escríbenos qué te gustaría ordenar o llámanos al *" + TELEFONO_OFICIAL + "*.";
        }

        Map<String, List<Producto>> grupos = agruparPorPlatoBase(menuDisponible);
        StringBuilder sb = new StringBuilder();
        sb.append("¡Claro que sí, ").append(cliente).append("! Aquí te comparto nuestro menú de hoy en *Restaurante Chino Chow Yinn* 🥡:\n");

        agregarSeccionPlato(sb, grupos, "Arroz con Todas las Carnes",
                "🍚", "Res, cerdo, pollo, jamón y camarón", true);
        agregarSeccionPlato(sb, grupos, "Arroz con Todas las Carnes con Pollo",
                "🍗", "Arroz con todas las carnes + 1 pollo", false);
        agregarSeccionValencianos(sb, grupos);
        agregarSeccionPlato(sb, grupos, "Arroz con Camarón y Pollo",
                "🍤", "Solo camarón y pollo desmechado", false);
        agregarSeccionPlato(sb, grupos, "Arroz Paisa",
                "🍛", "Res, cerdo, pollo, jamón, chicharrón y chorizo", false);
        agregarSeccionPlato(sb, grupos, "Chop Suey",
                "🥢", "Verduras con todas las carnes y camarones", false);
        agregarSeccionPlato(sb, grupos, "Spaguettis Chinos",
                "🍜", "Con todas las carnes y camarones", false);
        agregarSeccionPlato(sb, grupos, "Tortilla China",
                "🥟", "Camarón, cerdo, pollo, jamón, papas y arroz chino", false);
        agregarSeccionPlato(sb, grupos, "Pollo Brostead",
                "🍗", null, false);
        agregarSeccionPlato(sb, grupos, "Pollo Asado o Frito",
                "🔥", "Especial de fin de semana y festivos", false);
        agregarExtrasSiExisten(sb, grupos);

        sb.append("\n🛵 *¡Recuerda que el domicilio es GRATIS!* (Efectivo o Nequi *")
                .append(NEQUI_OFICIAL)
                .append("*).\n¿Qué te provoca ordenar hoy?");
        return sb.toString();
    }

    private static void agregarSeccionValencianos(StringBuilder sb, Map<String, List<Producto>> grupos) {
        List<Producto> conPollo = grupos.remove("Arroz a la Valenciana con Pollo");
        List<Producto> conBroaster = grupos.remove("Arroz a la Valenciana con Pollo Broaster");
        List<Producto> conCostilla = grupos.remove("Arroz a la Valenciana con Costilla");

        if ((conPollo == null || conPollo.isEmpty())
                && (conBroaster == null || conBroaster.isEmpty())
                && (conCostilla == null || conCostilla.isEmpty())) {
            return;
        }

        sb.append("\n🥘 *Arroz a la Valenciana* (Arroz sencillo + papa y ensalada)\n");
        if (conPollo != null && !conPollo.isEmpty()) {
            sb.append("• *Con Pollo:* ").append(formatearTamanosCompactos(conPollo)).append("\n");
        }
        if (conBroaster != null && !conBroaster.isEmpty()) {
            sb.append("• *Con Pollo Broaster:* ").append(formatearTamanosCompactos(conBroaster)).append("\n");
        }
        if (conCostilla != null && !conCostilla.isEmpty()) {
            sb.append("• *Con Costilla (1 lb):* ").append(formatearTamanosCompactos(conCostilla)).append("\n");
        }
    }

    private static void agregarSeccionPlato(
            StringBuilder sb,
            Map<String, List<Producto>> grupos,
            String nombreBase,
            String emoji,
            String subtitulo,
            boolean formatoListaVertical
    ) {
        List<Producto> items = grupos.remove(nombreBase);
        if (items == null || items.isEmpty()) {
            return;
        }
        sb.append("\n").append(emoji).append(" *").append(nombreBase).append("*");
        if (subtitulo != null && !subtitulo.isBlank()) {
            sb.append(" (").append(subtitulo).append(")");
        }
        sb.append("\n");

        List<Producto> ordenados = ordenarPorPrecioAsc(items);
        if (formatoListaVertical) {
            for (Producto p : ordenados) {
                sb.append("• ").append(extraerPresentacion(p.nombre()))
                        .append(": ").append(formatearPesos(p.precioUnitario())).append("\n");
            }
        } else {
            sb.append("• ").append(formatearTamanosCompactos(ordenados)).append("\n");
        }
    }

    private static void agregarExtrasSiExisten(StringBuilder sb, Map<String, List<Producto>> restantes) {
        if (restantes.isEmpty()) {
            return;
        }
        for (Map.Entry<String, List<Producto>> entry : restantes.entrySet()) {
            List<Producto> items = ordenarPorPrecioAsc(entry.getValue());
            if (!items.isEmpty()) {
                sb.append("\n🥤 *").append(entry.getKey()).append("*\n");
                sb.append("• ").append(formatearTamanosCompactos(items)).append("\n");
            }
        }
    }

    private static String formatearTamanosCompactos(List<Producto> items) {
        return ordenarPorPrecioAsc(items).stream()
                .map(p -> {
                    String pres = extraerPresentacion(p.nombre());
                    if (pres.equalsIgnoreCase(p.nombre().trim())) {
                        return formatearPesos(p.precioUnitario());
                    }
                    return pres + " (" + formatearPesos(p.precioUnitario()) + ")";
                })
                .collect(Collectors.joining(", "));
    }

    private static List<Producto> ordenarPorPrecioAsc(List<Producto> items) {
        return items.stream()
                .sorted(Comparator.comparing(Producto::precioUnitario))
                .toList();
    }

    private static Map<String, List<Producto>> agruparPorPlatoBase(List<Producto> productos) {
        Map<String, List<Producto>> mapa = new LinkedHashMap<>();
        for (Producto p : productos) {
            if (p.nombre() == null) {
                continue;
            }
            String limpio = p.nombre().replaceAll("\\s*\\(Fines de semana\\)", "").trim();
            int idx = limpio.indexOf(" - ");
            String base = idx > 0 ? limpio.substring(0, idx).trim() : limpio;
            mapa.computeIfAbsent(base, k -> new java.util.ArrayList<>()).add(p);
        }
        return mapa;
    }

    private static String extraerPresentacion(String nombreCompleto) {
        if (nombreCompleto == null) {
            return "";
        }
        String sinFinde = nombreCompleto.replaceAll("\\s*\\(Fines de semana\\)", "").trim();
        int idx = sinFinde.indexOf(" - ");
        return idx > 0 ? sinFinde.substring(idx + 3).trim() : sinFinde;
    }

    private static String construirRespuestaSaludoYHorario(String cliente, ZonedDateTime ahora, boolean detallarHorario) {
        DayOfWeek dia = ahora.getDayOfWeek();
        LocalTime hora = ahora.toLocalTime();
        boolean esFinDeSemana = dia == DayOfWeek.SATURDAY || dia == DayOfWeek.SUNDAY;

        LocalTime apertura = esFinDeSemana ? LocalTime.of(9, 0) : LocalTime.of(10, 0);
        LocalTime cierreDomicilios = esFinDeSemana ? LocalTime.of(21, 0) : LocalTime.of(18, 0);

        boolean domiciliosActivos = !hora.isBefore(apertura) && !hora.isAfter(cierreDomicilios);
        String saludo = obtenerSaludoPorHora(hora);

        if (domiciliosActivos && !detallarHorario) {
            String horaTope = esFinDeSemana ? "9:00 p. m." : "6:00 p. m.";
            return "¡Hola, " + cliente + "! " + saludo + " 😊 ¡Claro que sí, ya estamos abiertos y con domicilios *GRATIS* disponibles hoy hasta las *"
                    + horaTope + "*! ¿Te gustaría que te comparta nuestro menú para elegir algo delicioso?";
        }

        String estadoActual = domiciliosActivos
                ? "✅ *En este momento estamos ABIERTOS con servicio de domicilio GRATIS.*"
                : "⏰ *En este momento nuestro servicio de domicilios está cerrado.*";

        return "¡Hola, " + cliente + "! " + saludo + "\n\n"
                + estadoActual + "\n"
                + "🕒 *Nuestros horarios en Chow Yinn:*\n"
                + "• *Lunes a Viernes:* 10:00 a. m. – 6:00 p. m.\n"
                + "• *Sábados, Domingos y Festivos:* 9:00 a. m. – 10:00 p. m. *(domicilios hasta las 9:00 p. m.)*\n\n"
                + (domiciliosActivos ? "¿Te comparto nuestro menú de hoy?" : "¡Te esperamos en nuestro horario de atención!");
    }

    private static String construirRespuestaEstadoPedido(String cliente, List<Pedido> pedidosRecientes) {
        if (pedidosRecientes == null || pedidosRecientes.isEmpty()) {
            return "¡Hola, " + cliente + "! No encontré ningún pedido reciente registrado con este número de WhatsApp. "
                    + "¿Te gustaría ver nuestro menú para hacer un pedido?";
        }
        Pedido ultimo = pedidosRecientes.getFirst();
        String factura = ultimo.factura() != null && ultimo.factura().numeroFactura() != null
                ? ultimo.factura().numeroFactura()
                : "#" + ultimo.id();
        String estadoTexto = traducirEstado(ultimo.estado());
        return "¡Hola, " + cliente + "! Tu último pedido *" + factura + "* (Total: *"
                + formatearPesos(ultimo.total()) + "*) figura actualmente: *" + estadoTexto + "*. "
                + "Si necesitas agregar algo más, dime con confianza.";
    }

    private static String traducirEstado(EstadoPedido estado) {
        if (estado == null) {
            return "Recibido";
        }
        return switch (estado) {
            case CONFIRMADO, PREPARANDO -> "En preparación en cocina 👨‍🍳";
            case LISTO_DESPACHO -> "Listo para salir con el domiciliario 📦";
            case EN_CAMINO -> "En camino a tu dirección 🛵";
            case ENTREGADO, ENTREGADO_EN_MESA, MESA_ATENDIDA -> "Entregado ✅";
            case CANCELADO -> "Cancelado ❌";
        };
    }

    private static boolean ultimoMensajeOfrecioMenu(List<MensajeHistorial> historial) {
        if (historial == null || historial.isEmpty()) {
            return false;
        }
        for (int i = historial.size() - 1; i >= 0; i--) {
            MensajeHistorial msg = historial.get(i);
            if ("model".equalsIgnoreCase(msg.rol()) && msg.contenido() != null) {
                String texto = normalizar(msg.contenido());
                boolean ofrecioMenu = texto.contains("comparta nuestro menu")
                        || texto.contains("comparto nuestro menu")
                        || texto.contains("ver nuestra carta")
                        || texto.contains("ver nuestro menu")
                        || texto.contains("ver el menu");
                boolean esConfirmacionPedido = texto.contains("confirmas") || texto.contains("resumen") || texto.contains("total a pagar");
                return ofrecioMenu && !esConfirmacionPedido;
            }
        }
        return false;
    }

    private static String obtenerSaludoPorHora(LocalTime hora) {
        if (hora.isBefore(LocalTime.NOON)) {
            return "Buenos días.";
        }
        if (hora.isBefore(LocalTime.of(18, 0))) {
            return "Buenas tardes.";
        }
        return "Buenas noches.";
    }

    private static String formatearPesos(BigDecimal valor) {
        if (valor == null) {
            return "$0";
        }
        DecimalFormatSymbols symbols = new DecimalFormatSymbols(Locale.of("es", "CO"));
        symbols.setGroupingSeparator('.');
        DecimalFormat df = new DecimalFormat("#,###", symbols);
        return "$" + df.format(valor);
    }

    private static String limpiarNombre(String nombrePerfil) {
        if (nombrePerfil == null || nombrePerfil.isBlank()) {
            return "bienvenido";
        }
        String primero = nombrePerfil.trim().split("\\s+")[0];
        return primero.isBlank() ? "bienvenido" : primero;
    }

    private static String normalizar(String input) {
        String sinTildes = Normalizer.normalize(input.toLowerCase(Locale.ROOT), Normalizer.Form.NFD)
                .replaceAll("\\p{M}+", "");
        return sinTildes
                .replaceAll("[^a-z0-9\\s]", " ")
                .replaceAll("\\s+", " ")
                .trim();
    }
}
