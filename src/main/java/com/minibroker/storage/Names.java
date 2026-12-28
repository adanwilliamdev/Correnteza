package com.minibroker.storage;

import java.util.regex.Pattern;

/** Nomes de tópico e grupo viram nomes de arquivo, então precisam ser validados. */
public final class Names {
    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9_-][A-Za-z0-9._-]{0,99}");

    private Names() {}

    public static String validate(String name) {
        if (name == null || !VALID.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "Nome inválido (use letras, números, '.', '_' ou '-', até 100 caracteres)");
        }
        return name;
    }
}
