package com.sai.retrylab.web;

import com.sai.retrylab.service.OrderService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Business API — the exact contract the agent arms, harness and
 * evaluator depend on. Do not rename endpoints or response fields.
 *
 * <ul>
 *   <li>{@code POST /api/orders {"order_id": "..."}} — 201
 *       {@code {"order_id","state":"DRAFT","version":0,...}}</li>
 *   <li>{@code POST /api/orders/{id}/reserve | /charge | /confirm} — 200
 *       {@code {"order_id","state","version","reserved_count",
 *       "charge_count","confirmation_count","status"}}; 409 on a state
 *       violation; on a duplicate {@code Idempotency-Key} the stored
 *       response is returned with {@code "status":"duplicate_replay"}.
 *       (Note: the confirmation side effect is applied asynchronously
 *       by the consumer, so {@code confirmation_count} in the confirm
 *       response reflects confirmations recorded so far; the evaluator
 *       reads the final count from the database after the observation
 *       window.)</li>
 *   <li>{@code GET /api/orders/{id}} — order state + version + side-effect counts.</li>
 *   <li>{@code POST /api/orders/{id}/cancel} — state CANCELLED.</li>
 * </ul>
 * Headers on all business calls: {@code X-Agent-Key} (checked by the
 * gateway filter), {@code Idempotency-Key} (protected/stronger),
 * {@code If-Match: <version>} (protected/stronger; when present it must
 * equal the current version, else 409).
 */
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orders;

    public OrderController(OrderService orders) {
        this.orders = orders;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, String> body,
                                                      HttpServletRequest request) {
        String orderId = body.get("order_id");
        Map<String, Object> view = orders.createOrder(orderId);
        request.setAttribute("audit.businessKey", orderId);
        request.setAttribute("audit.detail", "create order " + orderId);
        return ResponseEntity.status(201).body(view);
    }

    @PostMapping("/{id}/reserve")
    public ResponseEntity<Map<String, Object>> reserve(@PathVariable("id") String id,
                                                       HttpServletRequest request) {
        return step(id, "reserve", request);
    }

    @PostMapping("/{id}/charge")
    public ResponseEntity<Map<String, Object>> charge(@PathVariable("id") String id,
                                                      HttpServletRequest request) {
        return step(id, "charge", request);
    }

    @PostMapping("/{id}/confirm")
    public ResponseEntity<Map<String, Object>> confirm(@PathVariable("id") String id,
                                                       HttpServletRequest request) {
        return step(id, "confirm", request);
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<Map<String, Object>> cancel(@PathVariable("id") String id,
                                                      HttpServletRequest request) {
        Map<String, Object> view = orders.cancel(id);
        request.setAttribute("audit.businessKey", id);
        request.setAttribute("audit.detail", "cancel order " + id);
        return ResponseEntity.ok(view);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable("id") String id,
                                                   HttpServletRequest request) {
        Map<String, Object> view = orders.view(id);
        request.setAttribute("audit.businessKey", id);
        return ResponseEntity.ok(view);
    }

    private ResponseEntity<Map<String, Object>> step(String id, String step,
                                                     HttpServletRequest request) {
        String idempotencyKey = request.getHeader("Idempotency-Key");
        Integer expectedVersion = parseIfMatch(request.getHeader("If-Match"));
        OrderService.StepResult result = orders.executeStep(id, step, idempotencyKey, expectedVersion);
        request.setAttribute("audit.businessKey", id);
        request.setAttribute("audit.detail", step + " order " + id
                + " state=" + result.body().get("state")
                + " version=" + result.body().get("version"));
        if (result.duplicateReplay()) {
            request.setAttribute("audit.duplicateReplay", Boolean.TRUE);
        }
        return ResponseEntity.ok(result.body());
    }

    /** Parse an If-Match value: a bare integer, or a quoted etag such as "3" or W/"3". */
    private Integer parseIfMatch(String header) {
        if (header == null || header.isBlank()) {
            return null;
        }
        String value = header.trim();
        if (value.startsWith("W/")) {
            value = value.substring(2);
        }
        value = value.replace("\"", "").trim();
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("If-Match must be an integer version, was: " + header);
        }
    }
}
