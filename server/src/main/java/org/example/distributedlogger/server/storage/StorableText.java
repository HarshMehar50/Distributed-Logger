package org.example.distributedlogger.server.storage;

import java.util.regex.Pattern;

public final class StorableText {

    // Valid in JSON but not in PostgreSQL: U+0000, and half of a surrogate pair such as an emoji that was
    // cut in two. Whole pairs do not match, because Java matches them as one character.
    private static final Pattern NOT_STORABLE = Pattern.compile("[\\x{0}\\x{D800}-\\x{DFFF}]");

    private StorableText() {
    }

    // Replaces what PostgreSQL cannot store. Searches need this too, to find what was stored.
    public static String of(String text) {
        return text == null ? null : NOT_STORABLE.matcher(text).replaceAll("\uFFFD");
    }

}
