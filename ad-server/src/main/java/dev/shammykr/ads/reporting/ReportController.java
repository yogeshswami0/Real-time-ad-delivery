package dev.shammykr.ads.reporting;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import dev.shammykr.ads.reporting.ReportService.Report;

/**
 * Advertiser reporting: totals and per-variant CTR from the Flink job's 1-minute aggregates.
 * Optional {@code ?minutes=N} limits the report to windows that started in the last N minutes.
 */
@RestController
@RequestMapping("/report")
public class ReportController {

    private final ReportService reports;

    public ReportController(ReportService reports) {
        this.reports = reports;
    }

    @GetMapping("/campaign/{id}")
    public Report campaign(@PathVariable String id, @RequestParam(required = false) Integer minutes) {
        return find("campaign", id, minutes);
    }

    @GetMapping("/experiment/{id}")
    public Report experiment(@PathVariable String id, @RequestParam(required = false) Integer minutes) {
        return find("experiment", id, minutes);
    }

    private Report find(String scope, String id, Integer minutes) {
        if (minutes != null && minutes <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "minutes must be positive");
        }
        return reports.report(scope, id, minutes).orElseThrow(() -> new ResponseStatusException(
                HttpStatus.NOT_FOUND, "no aggregates yet for " + scope + " " + id));
    }
}
