package org.seattleoba.lambda.requesthandler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.seattleoba.data.dynamodb.bean.BevyTicket;
import org.seattleoba.lambda.model.BevyRosterImportRequest;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.dynamodb.services.local.embedded.DynamoDBEmbedded;

class BevyTicketImportRequestHandlerTest {
  private static final String CSV =
      """
      Ticket number,Order number,Paid by (name),Ticket title,Paid date (UTC),Checkin Date (UTC),\
      Access code,Price
      TTA25062005,TTE25065088,SeattleOBA,General Admission,2025-11-11 00:48:57+00:00,\
      2025-11-15 18:30:00+00:00,CODE,12.50
      TTA25062006,TTE25065089,Viewer,Free,,,,
      """;

  private static final Integer EVENT_ID = 768;

  private final S3Client s3Client = mock(S3Client.class);
  private DynamoDbTable<BevyTicket> table;
  private BevyTicketImportRequestHandler handler;

  @BeforeEach
  void setUp() {
    final DynamoDbEnhancedClient client =
        DynamoDbEnhancedClient.builder()
            .dynamoDbClient(DynamoDBEmbedded.create().dynamoDbClient())
            .build();
    final DynamoDbTable<BevyTicket> realTable =
        client.table("BevyTickets", TableSchema.fromBean(BevyTicket.class));
    realTable.createTable();
    table = spy(realTable);
    handler = new BevyTicketImportRequestHandler(s3Client, table);
  }

  @Test
  void createsNewTicketsWithOneQueryAndNoReadsPerTicket() {
    // The same ticket number in another event isn't this event's ticket.
    final BevyTicket otherEvent = new BevyTicket();
    otherEvent.setEventId(1);
    otherEvent.setId(62005);
    otherEvent.setTicketId("TTA25062005");
    table.putItem(otherEvent);
    clearInvocations((Object) table);

    assertEquals(2, importCsv(CSV));

    verify(table, times(1)).query(any(QueryConditional.class));
    verify(table, never()).getItem(any(BevyTicket.class));
    verify(table, times(2)).putItem(any(BevyTicket.class));
    verify(table, never()).updateItem(any(BevyTicket.class));
    final BevyTicket created = stored(62005);
    assertEquals("TTE25065088", created.getOrderId());
    assertEquals(0, new BigDecimal("12.50").compareTo(created.getPrice()));
    assertEquals(1_762_822_137L, created.getPurchaseDate());
    assertEquals(0, BigDecimal.ZERO.compareTo(stored(62006).getPrice()));
  }

  @Test
  void writesNothingWhenTheExportHasNotChanged() {
    importCsv(CSV);
    clearInvocations((Object) table);

    assertEquals(0, importCsv(CSV));

    verify(table, never()).putItem(any(BevyTicket.class));
    verify(table, never()).updateItem(any(BevyTicket.class));
  }

  @Test
  void updatesOnlyTheTicketsThatChanged() {
    importCsv(CSV);
    clearInvocations((Object) table);
    final String checkedIn =
        CSV.replace(
            "TTE25065089,Viewer,Free,,,,", "TTE25065089,Viewer,Free,,2025-11-15 19:00:00+00:00,,");

    assertEquals(1, importCsv(checkedIn));

    final ArgumentCaptor<BevyTicket> updated = ArgumentCaptor.forClass(BevyTicket.class);
    verify(table).updateItem(updated.capture());
    assertEquals(62006, updated.getValue().getId());
    verify(table, never()).putItem(any(BevyTicket.class));
    assertEquals(1_763_233_200L, stored(62006).getCheckInDate());
  }

  @Test
  void readsEveryPageOfExistingTickets() {
    // Large rows, so the event's tickets span more than one 1 MB query page.
    final StringBuilder csv =
        new StringBuilder(
            "Ticket number,Order number,Paid by (name),Ticket title,Paid date (UTC),"
                + "Checkin Date (UTC),Access code,Price\n");
    final String padding = "x".repeat(10_000);
    for (int i = 0; i < 150; i++) {
      csv.append("TTA2510%04d,TTE1,Viewer,%s,,,,\n".formatted(i, padding));
    }
    assertEquals(150, importCsv(csv.toString()));

    assertEquals(0, importCsv(csv.toString()));
  }

  @Test
  void failsWhenTheExportCannotBeRead() {
    final InputStream broken =
        new InputStream() {
          @Override
          public int read() throws IOException {
            throw new IOException("reset");
          }

          @Override
          public void close() throws IOException {
            throw new IOException("close failed");
          }
        };
    when(s3Client.getObject(any(GetObjectRequest.class)))
        .thenReturn(new ResponseInputStream<>(GetObjectResponse.builder().build(), broken));

    assertThrows(
        RuntimeException.class,
        () -> handler.handleRequest(new BevyRosterImportRequest(EVENT_ID, "bucket", "key"), null));
  }

  private int importCsv(final String body) {
    when(s3Client.getObject(any(GetObjectRequest.class))).thenReturn(csv(body));
    return handler
        .handleRequest(new BevyRosterImportRequest(EVENT_ID, "bucket", "roster.csv"), null)
        .recordsImported();
  }

  private BevyTicket stored(final int id) {
    return table.getItem(Key.builder().partitionValue(EVENT_ID).sortValue(id).build());
  }

  private static ResponseInputStream<GetObjectResponse> csv(final String body) {
    return new ResponseInputStream<>(
        GetObjectResponse.builder().build(),
        new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)));
  }
}
