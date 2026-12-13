package dev.ledger;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public class LedgerException extends ResponseStatusException {
    public LedgerException(HttpStatus status, String reason) {
        super(status, reason);
    }
}
