package dev.ledger;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
public class LedgerController {
    public record NewAccount(String owner, long openingBalance) {}
    public record NewTransfer(long from, long to, long amount) {}

    private final LedgerService ledger;

    public LedgerController(LedgerService ledger) {
        this.ledger = ledger;
    }

    @PostMapping("/accounts")
    @ResponseStatus(HttpStatus.CREATED)
    public LedgerService.Account create(@RequestBody NewAccount req) {
        return ledger.createAccount(req.owner(), req.openingBalance());
    }

    @GetMapping("/accounts/{id}")
    public LedgerService.Account get(@PathVariable long id) {
        return ledger.account(id);
    }

    @PostMapping("/transfers")
    public LedgerService.Transfer transfer(@RequestHeader("Idempotency-Key") String key,
                                           @RequestBody NewTransfer req) {
        return ledger.transfer(key, req.from(), req.to(), req.amount());
    }

    @GetMapping("/accounts/{id}/statement")
    public List<LedgerService.Entry> statement(@PathVariable long id,
            @RequestParam(defaultValue = "9223372036854775807") long before,
            @RequestParam(defaultValue = "20") int limit) {
        return ledger.statement(id, before, limit);
    }
}
