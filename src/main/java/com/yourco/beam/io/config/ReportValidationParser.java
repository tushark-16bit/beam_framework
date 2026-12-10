package com.yourco.beam.io.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.yourco.beam.model.email.ReportEmailConfig;
import com.yourco.beam.model.report.ReportEmailRule;
import com.yourco.beam.model.report.ReportValidation;
import com.yourco.beam.model.report.ReportValidation.Operator;
import com.yourco.beam.model.report.ReportValidation.ValueSource;
import com.yourco.beam.model.report.ValidationCondition;
import com.yourco.beam.model.report.ValidationCondition.Kind;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Parses the post-report validation blocks of a report config: {@code validations},
 * {@code email_rules} and {@code email_templates}. Strict — any malformed entry throws
 * {@link IllegalArgumentException}, which fails the config load with a message naming the entry.
 */
final class ReportValidationParser {

    private ReportValidationParser() {}

    static List<ReportValidation> parseValidations(JsonNode node) {
        List<ReportValidation> out = new ArrayList<>();
        if (node == null || node.isMissingNode() || node.isNull()) return out;
        requireArray(node, "validations");
        for (JsonNode v : node) {
            String name = text(v, "name");
            Operator op = Operator.parse(text(v, "operator"));
            List<ValueSource> expected = parseExpected(v.path("expected"), name);
            BigDecimal abs = null;
            BigDecimal pct = null;
            JsonNode tol = v.path("tolerance");
            if (!tol.isMissingNode() && !tol.isNull()) {
                if (!tol.isObject()) {
                    throw new IllegalArgumentException("validation '" + name + "': tolerance must be {\"abs\": n} or {\"pct\": n}");
                }
                abs = decimal(tol.get("abs"), name, "tolerance.abs");
                pct = decimal(tol.get("pct"), name, "tolerance.pct");
            }
            out.add(new ReportValidation(name, text(v, "query"), op, expected, abs, pct,
                optText(v, "pass_message"), optText(v, "fail_message"),
                ReportValidation.Severity.parse(optText(v, "severity"))));
        }
        return out;
    }

    private static String optText(JsonNode v, String field) {
        JsonNode n = v.path(field);
        return n.isMissingNode() || n.isNull() ? null : n.asText();
    }

    private static List<ValueSource> parseExpected(JsonNode e, String name) {
        List<ValueSource> out = new ArrayList<>();
        if (e == null || e.isMissingNode() || e.isNull()) {
            throw new IllegalArgumentException("validation '" + name + "' has no 'expected'");
        }
        if (e.isArray()) {
            for (JsonNode item : e) out.add(valueSource(item, name));
        } else {
            out.add(valueSource(e, name));
        }
        return out;
    }

    private static ValueSource valueSource(JsonNode n, String name) {
        if (n.isObject()) {
            JsonNode q = n.get("query");
            if (q == null || !q.isTextual() || q.asText().isBlank() || n.size() != 1) {
                throw new IllegalArgumentException("validation '" + name
                    + "': an expected object must be exactly {\"query\": \"SELECT ...\"}");
            }
            return ValueSource.ofQuery(q.asText());
        }
        if (n.isValueNode() && !n.isNull()) return ValueSource.ofLiteral(n.asText());
        throw new IllegalArgumentException("validation '" + name + "': expected must be a number, text or {\"query\": ...}");
    }

    static List<ReportEmailRule> parseEmailRules(JsonNode node) {
        List<ReportEmailRule> out = new ArrayList<>();
        if (node == null || node.isMissingNode() || node.isNull()) return out;
        requireArray(node, "email_rules");
        int i = 0;
        for (JsonNode r : node) {
            i++;
            String name = r.hasNonNull("name") ? r.get("name").asText() : "rule" + i;
            out.add(new ReportEmailRule(name, parseCondition(r.path("when")), r.path("template").asText(null)));
        }
        return out;
    }

    static ValidationCondition parseCondition(JsonNode n) {
        if (n == null || n.isMissingNode() || n.isNull()) {
            throw new IllegalArgumentException("an email rule needs a 'when'");
        }
        if (n.isTextual()) {
            return switch (n.asText().trim().toUpperCase()) {
                case "ALL_PASS" -> ValidationCondition.leaf(Kind.ALL_PASS, List.of());
                case "ANY_FAIL" -> ValidationCondition.leaf(Kind.ANY_FAIL, List.of());
                case "DEFAULT"  -> ValidationCondition.always();
                default -> throw new IllegalArgumentException("Unknown 'when' text '" + n.asText()
                    + "' — expected ALL_PASS, ANY_FAIL, DEFAULT or an object");
            };
        }
        if (!n.isObject() || n.size() != 1) {
            throw new IllegalArgumentException("a 'when' object must have exactly one key "
                + "(pass, fail, any_fail, all_pass, any_pass, all_fail, and, or, not): " + n);
        }
        Iterator<Map.Entry<String, JsonNode>> it = n.fields();
        Map.Entry<String, JsonNode> e = it.next();
        String key = e.getKey().toLowerCase();
        JsonNode v = e.getValue();
        return switch (key) {
            case "pass" -> ValidationCondition.leaf(Kind.PASS, List.of(oneName(v, key)));
            case "fail" -> ValidationCondition.leaf(Kind.FAIL, List.of(oneName(v, key)));
            case "any_fail" -> ValidationCondition.leaf(Kind.ANY_FAIL, names(v, key));
            case "all_pass" -> ValidationCondition.leaf(Kind.ALL_PASS, names(v, key));
            case "any_pass" -> ValidationCondition.leaf(Kind.ANY_PASS, names(v, key));
            case "all_fail" -> ValidationCondition.leaf(Kind.ALL_FAIL, names(v, key));
            case "and" -> ValidationCondition.and(children(v, key));
            case "or"  -> ValidationCondition.or(children(v, key));
            case "not" -> ValidationCondition.not(parseCondition(v));
            default -> throw new IllegalArgumentException("Unknown 'when' key '" + e.getKey() + "'");
        };
    }

    private static String oneName(JsonNode v, String key) {
        if (!v.isTextual() || v.asText().isBlank()) {
            throw new IllegalArgumentException("'" + key + "' takes one validation name, e.g. {\"" + key + "\": \"total_matches\"}");
        }
        return v.asText();
    }

    private static List<String> names(JsonNode v, String key) {
        List<String> out = new ArrayList<>();
        if (v.isNull() || v.isMissingNode()) return out;
        if (v.isTextual()) { out.add(v.asText()); return out; }
        if (!v.isArray()) {
            throw new IllegalArgumentException("'" + key + "' takes a list of validation names");
        }
        for (JsonNode item : v) out.add(item.asText());
        return out;
    }

    private static List<ValidationCondition> children(JsonNode v, String key) {
        if (!v.isArray()) throw new IllegalArgumentException("'" + key + "' takes a list of conditions");
        List<ValidationCondition> out = new ArrayList<>();
        for (JsonNode item : v) out.add(parseCondition(item));
        return out;
    }

    static Map<String, ReportEmailConfig> parseEmailTemplates(JsonNode node) {
        Map<String, ReportEmailConfig> out = new LinkedHashMap<>();
        if (node == null || node.isMissingNode() || node.isNull()) return out;
        if (!node.isObject()) {
            throw new IllegalArgumentException("email_templates must be an object of name → email settings");
        }
        node.fields().forEachRemaining(e -> {
            JsonNode t = e.getValue();
            List<String> to = list(t.path("to_list"));
            if (to.isEmpty()) {
                throw new IllegalArgumentException("email_templates." + e.getKey() + " needs a non-empty to_list");
            }
            out.put(e.getKey(), new ReportEmailConfig(
                to, list(t.path("cc_list")),
                t.hasNonNull("subject_template") ? t.get("subject_template").asText() : null,
                t.hasNonNull("body_template") ? t.get("body_template").asText() : null,
                t.hasNonNull("from_address") ? t.get("from_address").asText() : null,
                t.path("encrypted").asBoolean(false),
                attachAll(t.path("attach_outputs")), attachNames(t.path("attach_outputs"), e.getKey())));
        });
        return out;
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    /** {@code attach_outputs}: true/false (default true) or a list of output names. */
    static boolean attachAll(JsonNode n) {
        return n.isMissingNode() || n.isNull() || n.isArray() || n.asBoolean(true);
    }

    /** The output names when {@code attach_outputs} is a list, else null; any other type is rejected. */
    static List<String> attachNames(JsonNode n, String where) {
        if (n.isMissingNode() || n.isNull() || n.isBoolean()) return null;
        if (!n.isArray()) {
            throw new IllegalArgumentException(where + ".attach_outputs must be true, false or a list of output names");
        }
        List<String> out = new ArrayList<>();
        for (JsonNode x : n) {
            if (!x.isTextual() || x.asText().isBlank()) {
                throw new IllegalArgumentException(where + ".attach_outputs must list output names as text");
            }
            out.add(x.asText());
        }
        return out;
    }

    private static List<String> list(JsonNode n) {
        List<String> out = new ArrayList<>();
        if (n == null || n.isMissingNode() || n.isNull()) return out;
        if (n.isArray()) {
            for (JsonNode i : n) if (!i.isNull() && !i.asText().isBlank()) out.add(i.asText().trim());
        } else {
            for (String s : n.asText().split("[,;]")) if (!s.isBlank()) out.add(s.trim());
        }
        return out;
    }

    private static void requireArray(JsonNode n, String what) {
        if (!n.isArray()) throw new IllegalArgumentException(what + " must be a JSON array");
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }

    private static BigDecimal decimal(JsonNode v, String name, String field) {
        if (v == null || v.isNull()) return null;
        try {
            return new BigDecimal(v.asText().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("validation '" + name + "': " + field + " '" + v.asText() + "' is not a number");
        }
    }
}
