package com.yourco.beam.model.report;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A condition over the outcomes of a report's validations, used by {@link ReportEmailRule#when}.
 * A failed OR errored validation counts as <em>not passed</em> everywhere.
 *
 * <pre>
 *   leaf   {"pass": "a"}   {"fail": "a"}
 *          {"any_fail": ["a","b"]}   {"all_pass": [...]}   {"any_pass": [...]}   {"all_fail": [...]}
 *          (an empty or missing list means "all validations")
 *   combine {"and": [c1, c2]}   {"or": [c1, c2]}   {"not": c}
 *   strings "ALL_PASS" = {"all_pass": []}   "ANY_FAIL" = {"any_fail": []}   "DEFAULT" = always true
 * </pre>
 */
public final class ValidationCondition implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum Kind { ALWAYS, PASS, FAIL, ANY_FAIL, ALL_PASS, ANY_PASS, ALL_FAIL, AND, OR, NOT }

    public final Kind kind;
    /** Validation names for the leaf kinds; empty = every validation (list kinds only). */
    public final List<String> names;
    public final List<ValidationCondition> children;

    private ValidationCondition(Kind kind, List<String> names, List<ValidationCondition> children) {
        this.kind     = kind;
        this.names    = Collections.unmodifiableList(new ArrayList<>(names));
        this.children = Collections.unmodifiableList(new ArrayList<>(children));
    }

    public static ValidationCondition always() {
        return new ValidationCondition(Kind.ALWAYS, List.of(), List.of());
    }

    public static ValidationCondition leaf(Kind kind, List<String> names) {
        switch (kind) {
            case PASS, FAIL -> {
                if (names.size() != 1) {
                    throw new IllegalArgumentException(kind + " takes exactly one validation name");
                }
            }
            case ANY_FAIL, ALL_PASS, ANY_PASS, ALL_FAIL -> { }
            default -> throw new IllegalArgumentException(kind + " is not a leaf condition");
        }
        return new ValidationCondition(kind, names, List.of());
    }

    public static ValidationCondition and(List<ValidationCondition> children) {
        requireChildren("and", children);
        return new ValidationCondition(Kind.AND, List.of(), children);
    }

    public static ValidationCondition or(List<ValidationCondition> children) {
        requireChildren("or", children);
        return new ValidationCondition(Kind.OR, List.of(), children);
    }

    public static ValidationCondition not(ValidationCondition child) {
        return new ValidationCondition(Kind.NOT, List.of(), List.of(child));
    }

    private static void requireChildren(String what, List<ValidationCondition> children) {
        if (children == null || children.size() < 2) {
            throw new IllegalArgumentException("'" + what + "' needs at least two conditions");
        }
    }

    /** Every validation name this condition mentions (for checking against the defined validations). */
    public Set<String> referencedNames() {
        Set<String> out = new LinkedHashSet<>(names);
        for (ValidationCondition c : children) out.addAll(c.referencedNames());
        return out;
    }

    /**
     * @param passed validation name → true when that validation passed (all validations present)
     */
    public boolean matches(Map<String, Boolean> passed) {
        switch (kind) {
            case ALWAYS:   return true;
            case PASS:     return passedOf(names.get(0), passed);
            case FAIL:     return !passedOf(names.get(0), passed);
            case ANY_FAIL: return scope(passed).stream().anyMatch(n -> !passed.get(n));
            case ALL_PASS: return scope(passed).stream().allMatch(passed::get);
            case ANY_PASS: return scope(passed).stream().anyMatch(passed::get);
            case ALL_FAIL: { List<String> s = scope(passed); return !s.isEmpty() && s.stream().noneMatch(passed::get); }
            case AND:      return children.stream().allMatch(c -> c.matches(passed));
            case OR:       return children.stream().anyMatch(c -> c.matches(passed));
            case NOT:      return !children.get(0).matches(passed);
            default:       throw new IllegalStateException("unknown condition " + kind);
        }
    }

    private List<String> scope(Map<String, Boolean> passed) {
        List<String> s = names.isEmpty() ? new ArrayList<>(passed.keySet()) : names;
        for (String n : s) passedOf(n, passed);   // fail loudly on an unknown name
        return s;
    }

    private static boolean passedOf(String name, Map<String, Boolean> passed) {
        Boolean p = passed.get(name);
        if (p == null) throw new IllegalStateException("condition refers to unknown validation '" + name + "'");
        return p;
    }
}
