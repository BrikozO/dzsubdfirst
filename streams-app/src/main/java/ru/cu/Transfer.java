package ru.cu;

/**
 * Перевод из входного топика: ключ – идентификатор, значение – «<со счёта> <на счёт> <сумма>».
 * <p/>
 * Живёт только внутри первой подтопологии (между dedup и ветвлением), через топики не передаётся,
 * поэтому Serde для него не нужен.
 *
 * @param raw       исходное значение записи – в таком виде дубль пишется в <префикс>.duplicates
 * @param duplicate true, если идентификатор уже встречался в пределах срока хранения
 */
record Transfer(String id, String from, String to, long amount, String raw, boolean duplicate) {

    /** Разбирает значение записи; для строки не по формату возвращает null. */
    static Transfer parse(String id, String raw) {
        if (id == null || raw == null) {
            return null;
        }
        String[] f = raw.trim().split(" +");
        if (f.length != 3 || f[0].isEmpty() || f[1].isEmpty()) {
            return null;
        }
        long amount;
        try {
            amount = Long.parseLong(f[2]);
        } catch (NumberFormatException e) {
            return null;
        }
        if (amount <= 0) {
            return null;
        }
        return new Transfer(id, f[0], f[1], amount, raw, false);
    }

    Transfer asDuplicate() {
        return new Transfer(id, from, to, amount, raw, true);
    }

    /** Проводка по счёту списания: «<id> -<сумма>». */
    String debitEntry() {
        return id + " -" + amount;
    }

    /** Проводка по счёту зачисления: «<id> +<сумма>». */
    String creditEntry() {
        return id + " +" + amount;
    }
}
