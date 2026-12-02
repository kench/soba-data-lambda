package org.seattleoba.lambda.requesthandler;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.inject.Inject;
import org.seattleoba.data.dynamodb.bean.BevyTicket;
import org.seattleoba.data.parser.BevyTicketCsvParser;
import org.seattleoba.data.util.BevyDateUtil;
import org.seattleoba.data.util.BevyTicketNumberUtil;
import org.seattleoba.lambda.model.BevyRosterImportRequest;
import org.seattleoba.lambda.model.BevyRosterImportResult;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

/** Imports a Bevy roster CSV export from S3 into the BevyTickets table. */
public class BevyTicketImportRequestHandler
    implements RequestHandler<BevyRosterImportRequest, BevyRosterImportResult> {
  private final S3Client s3Client;
  private final DynamoDbTable<BevyTicket> bevyTicketDynamoDbTable;

  /**
   * Creates the handler.
   *
   * @param s3Client S3 client used to read the export
   * @param bevyTicketDynamoDbTable BevyTickets table
   */
  @Inject
  public BevyTicketImportRequestHandler(
      final S3Client s3Client, final DynamoDbTable<BevyTicket> bevyTicketDynamoDbTable) {
    this.s3Client = s3Client;
    this.bevyTicketDynamoDbTable = bevyTicketDynamoDbTable;
  }

  @Override
  public BevyRosterImportResult handleRequest(
      final BevyRosterImportRequest request, final Context context) {
    final BevyTicketCsvParser bevyTicketCsvParser = new BevyTicketCsvParser();
    final GetObjectRequest getObjectRequest =
        GetObjectRequest.builder().bucket(request.bucketName()).key(request.objectKey()).build();
    final List<org.seattleoba.data.model.BevyTicket> bevyTickets;

    try (final ResponseInputStream<GetObjectResponse> responseInputStream =
        s3Client.getObject(getObjectRequest)) {
      bevyTickets = bevyTicketCsvParser.parseCsvFile(responseInputStream);
    } catch (final IOException exception) {
      throw new RuntimeException(exception);
    }

    // Every ticket already stored for the event, by ticket number: one paginated query instead
    // of a read per row of the export.
    final Map<Integer, BevyTicket> existingTickets = new HashMap<>();
    bevyTicketDynamoDbTable
        .query(QueryConditional.keyEqualTo(Key.builder().partitionValue(request.eventId()).build()))
        .items()
        .forEach(ticket -> existingTickets.put(ticket.getId(), ticket));

    // Writes only the tickets that are new or have changed since the last import.
    int recordsImported = 0;
    for (final org.seattleoba.data.model.BevyTicket row : bevyTickets) {
      final BevyTicket ticket = toBean(request.eventId(), row);
      final BevyTicket existingTicket = existingTickets.get(ticket.getId());
      if (Objects.isNull(existingTicket)) {
        bevyTicketDynamoDbTable.putItem(ticket);
        recordsImported++;
      } else if (!sameContents(existingTicket, ticket)) {
        bevyTicketDynamoDbTable.updateItem(ticket);
        recordsImported++;
      }
    }

    return new BevyRosterImportResult(recordsImported);
  }

  /**
   * Converts a row of the Bevy export to the stored form.
   *
   * @param eventId Bevy event ID
   * @param row the row
   * @return the ticket to store
   */
  private static BevyTicket toBean(
      final Integer eventId, final org.seattleoba.data.model.BevyTicket row) {
    final BevyTicket bevyTicket = new BevyTicket();
    bevyTicket.setAccessCode(row.accessCode());
    if (Objects.nonNull(row.checkInDate()) && !row.checkInDate().isEmpty()) {
      bevyTicket.setCheckInDate(BevyDateUtil.toUnixEpochInSeconds(row.checkInDate()));
    }
    bevyTicket.setEventId(eventId);
    bevyTicket.setId(BevyTicketNumberUtil.toInteger(row.ticketNumber()));
    bevyTicket.setTicketId(row.ticketNumber());
    bevyTicket.setOrderId(row.orderNumber());
    if (Objects.nonNull(row.price()) && !row.price().isEmpty()) {
      bevyTicket.setPrice(new BigDecimal(row.price()));
    } else {
      bevyTicket.setPrice(new BigDecimal(0));
    }
    if (Objects.nonNull(row.purchaseDate()) && !row.purchaseDate().isEmpty()) {
      bevyTicket.setPurchaseDate(BevyDateUtil.toUnixEpochInSeconds(row.purchaseDate()));
    }
    bevyTicket.setPurchaserName(row.purchaserName());
    bevyTicket.setTicketType(row.ticketType());
    return bevyTicket;
  }

  /**
   * Returns whether two tickets hold the same data. {@code BevyTicket} has no {@code equals}, and
   * prices compare by value, so 12.50 from the export matches 12.5 read back from DynamoDB.
   */
  private static boolean sameContents(final BevyTicket stored, final BevyTicket imported) {
    return Objects.equals(stored.getEventId(), imported.getEventId())
        && Objects.equals(stored.getId(), imported.getId())
        && Objects.equals(stored.getTicketId(), imported.getTicketId())
        && Objects.equals(stored.getOrderId(), imported.getOrderId())
        && Objects.equals(stored.getPurchaserName(), imported.getPurchaserName())
        && Objects.equals(stored.getTicketType(), imported.getTicketType())
        && Objects.equals(stored.getPurchaseDate(), imported.getPurchaseDate())
        && Objects.equals(stored.getCheckInDate(), imported.getCheckInDate())
        && Objects.equals(stored.getAccessCode(), imported.getAccessCode())
        && samePrice(stored.getPrice(), imported.getPrice());
  }

  private static boolean samePrice(final BigDecimal stored, final BigDecimal imported) {
    if (Objects.isNull(stored) || Objects.isNull(imported)) {
      return Objects.isNull(stored) && Objects.isNull(imported);
    }
    return stored.compareTo(imported) == 0;
  }
}
