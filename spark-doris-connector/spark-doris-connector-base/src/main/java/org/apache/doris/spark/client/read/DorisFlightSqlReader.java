// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.spark.client.read;

import org.apache.doris.sdk.thrift.TPrimitiveType;
import org.apache.doris.spark.client.DorisFrontendClient;
import org.apache.doris.spark.client.entity.DorisReaderPartition;
import org.apache.doris.spark.client.entity.Frontend;
import org.apache.doris.spark.config.DorisConfig;
import org.apache.doris.spark.config.DorisOptions;
import org.apache.doris.spark.config.DorisTlsOptions;
import org.apache.doris.spark.exception.DorisException;
import org.apache.doris.spark.exception.DorisRuntimeException;
import org.apache.doris.spark.exception.OptionRequiredException;
import org.apache.doris.spark.exception.ShouldNeverHappenException;
import org.apache.doris.spark.rest.models.Field;
import org.apache.doris.spark.rest.models.Schema;
import org.apache.doris.spark.util.DorisTlsContextFactory;

import org.apache.arrow.adbc.core.AdbcConnection;
import org.apache.arrow.adbc.core.AdbcDatabase;
import org.apache.arrow.adbc.core.AdbcDriver;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatement;
import org.apache.arrow.adbc.driver.flightsql.FlightSqlConnectionProperties;
import org.apache.arrow.adbc.driver.flightsql.FlightSqlDriver;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

public class DorisFlightSqlReader extends DorisReader {

    private static final Logger log = LoggerFactory.getLogger(DorisFlightSqlReader.class);
    private final AtomicBoolean endOfStream = new AtomicBoolean(false);
    private final DorisFrontendClient frontendClient;
    private final Schema schema;
    private AdbcConnection connection;
    private final ArrowReader arrowReader;
    private final Boolean datetimeJava8ApiEnabled;
    private final boolean arrayNativeType;
    private int totalBatches = 0;
    private long totalRows = 0;

    public DorisFlightSqlReader(DorisReaderPartition partition) throws Exception {
        super(partition);
        this.frontendClient = new DorisFrontendClient(partition.getConfig());
        Exception tx = null;
        for (Frontend frontend : frontendClient.getFrontends()) {
            try {
                this.connection = initializeConnection(frontend, partition.getConfig());
                tx = null;
                break;
            } catch (OptionRequiredException e) {
                throw new DorisException("init adbc connection failed", e);
            } catch (AdbcException e) {
                frontendClient.getFrontends().reportFailed(frontend);
                log.warn("init adbc connection failed with fe: " + frontend.getHost(), e);
                tx = new DorisException("init adbc connection failed", e);
            }
        }
        if (tx != null) {
            throw tx;
        }
        this.schema = processDorisSchema(partition);
        this.arrowReader = executeQuery();
        this.datetimeJava8ApiEnabled = partition.getDateTimeJava8APIEnabled();
        this.arrayNativeType = config.getValue(DorisOptions.DORIS_READ_ARRAY_NATIVE_TYPE);
    }

    @Override
    public boolean hasNext() throws DorisException {
        if (!endOfStream.get() && (rowBatch == null || !rowBatch.hasNext())) {
            try {
                long batchStart = System.currentTimeMillis();
                endOfStream.set(!arrowReader.loadNextBatch());
                if (!endOfStream.get()) {
                    VectorSchemaRoot root = arrowReader.getVectorSchemaRoot();
                    int rows = root.getRowCount();
                    totalBatches++;
                    totalRows += rows;
                    log.info("Batch loaded: tablet={}, rows={}, cost={}ms",
                            Arrays.toString(partition.getTablets()), rows, System.currentTimeMillis() - batchStart);
                } else {
                    log.info("No more data from tablet={}", Arrays.toString(partition.getTablets()));
                }
            } catch (IOException e) {
                throw new DorisException(e);
            }
            if (!endOfStream.get()) {
                rowBatch = new RowBatch(arrowReader, schema, datetimeJava8ApiEnabled, arrayNativeType);
            }
        }
        return !endOfStream.get();
    }

    @Override
    public Object next() throws DorisException {
        if (!hasNext()) {
            throw new ShouldNeverHappenException();
        }
        return rowBatch.next().toArray();
    }

    @Override
    public void close() {
        log.info("Partition read finished: tablet={}, batches={}, totalRows={}",
                partition.getTablets(), totalBatches, totalRows);
        if (rowBatch != null) {
            rowBatch.close();
        }
        if (arrowReader != null) {
            try {
                arrowReader.close();
            } catch (IOException e) {
                log.warn("close arrow reader error", e);
            }
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception e) {
                log.warn("close adbc connection error", e);
            }
        }
        try {
            frontendClient.close();
        } catch (IOException e) {
            log.warn("close frontend client error", e);
        }
    }

    private AdbcConnection initializeConnection(Frontend frontend, DorisConfig config) throws OptionRequiredException, AdbcException {
        BufferAllocator allocator = new RootAllocator();
        FlightSqlDriver driver = new FlightSqlDriver(allocator);
        DorisTlsOptions tlsOptions = config.getTlsOptions();
        InputStream rootCertificates = null;
        if (tlsOptions.isEnabledFor(DorisTlsOptions.Protocol.ARROW_FLIGHT)
                && !tlsOptions.getCaCertificatePath().isEmpty()) {
            rootCertificates = DorisTlsContextFactory.openCaCertificate(tlsOptions);
        }
        try (InputStream certificates = rootCertificates) {
            Map<String, Object> params = createConnectionParameters(
                    frontend.getHost(),
                    frontend.getFlightSqlPort(),
                    config,
                    certificates);
            AdbcDatabase database = driver.open(params);
            return database.connect();
        } catch (IOException e) {
            throw new DorisRuntimeException(
                    "Unable to close the Doris TLS CA certificate stream", e);
        }
    }

    static Map<String, Object> createConnectionParameters(
            String host, int port, DorisConfig config, InputStream rootCertificates)
            throws OptionRequiredException {
        DorisTlsOptions tlsOptions = config.getTlsOptions();
        boolean tlsEnabled =
                tlsOptions.isEnabledFor(DorisTlsOptions.Protocol.ARROW_FLIGHT);
        if (tlsEnabled && tlsOptions.isSkipHostnameVerification()) {
            throw new DorisRuntimeException(
                    "Arrow Flight does not support doris.tls.skip-hostname-verification "
                            + "without disabling certificate verification");
        }

        Map<String, Object> params = new HashMap<>();
        Location location = tlsEnabled
                ? Location.forGrpcTls(host, port)
                : Location.forGrpcInsecure(host, port);
        AdbcDriver.PARAM_URI.set(params, location.getUri().toString());
        AdbcDriver.PARAM_USERNAME.set(params, config.getValue(DorisOptions.DORIS_USER));
        AdbcDriver.PARAM_PASSWORD.set(params, config.getValue(DorisOptions.DORIS_PASSWORD));
        if (tlsEnabled && rootCertificates != null) {
            FlightSqlConnectionProperties.TLS_ROOT_CERTS.set(params, rootCertificates);
        }
        return params;
    }

    private ArrowReader executeQuery() throws AdbcException, OptionRequiredException {
        AdbcStatement statement = connection.createStatement();
        String flightSql = generateQuerySql(partition);
        log.info("Query SQL Sending to Doris FE is: {}", flightSql);
        statement.setSqlQuery(flightSql);
        long start = System.currentTimeMillis();
        AdbcStatement.QueryResult queryResult = statement.executeQuery();
        log.info("Query submitted, tablet={}, cost={}ms", Arrays.toString(partition.getTablets()), System.currentTimeMillis() - start);
        return queryResult.getReader();
    }

    protected String generateQuerySql(DorisReaderPartition partition) throws OptionRequiredException {
        String columns = String.join(",", partition.getReadColumns());
        String fullTableName = config.getValue(DorisOptions.DORIS_TABLE_IDENTIFIER);
        String tablets = partition.getTablets().length == 0 ? ""
                : String.format("TABLET(%s)", StringUtils.join(partition.getTablets(), ","));
        String predicates = partition.getFilters().length == 0 ? "" : " WHERE " + String.join(" AND ", partition.getFilters());
        String limit = partition.getLimit() > 0 ? " LIMIT " + partition.getLimit() : "";
        return generateQueryPrefix() + String.format("SELECT %s%s FROM %s %s%s%s",
                generateQueryHint(), columns, fullTableName, tablets, predicates, limit);
    }

    private String generateQueryHint() throws OptionRequiredException {
        int queryTimeout = config.getValue(DorisOptions.DORIS_REQUEST_QUERY_TIMEOUT_S);
        long execMemLimit = config.getValue(DorisOptions.DORIS_EXEC_MEM_LIMIT);
        int batchSize = Math.min(config.getValue(DorisOptions.DORIS_BATCH_SIZE), DorisOptions.DORIS_BATCH_SIZE_MAX);
        List<String> hints = new ArrayList<>();
        hints.add("query_timeout=" + queryTimeout);
        hints.add("exec_mem_limit=" + execMemLimit);
        hints.add("batch_size=" + batchSize);
        return String.format("/*+ SET_VAR(%s) */ ", String.join(", ", hints));
    }

    private String generateQueryPrefix() throws OptionRequiredException {
        String prefix = config.getValue(DorisOptions.DORIS_READ_FLIGHT_SQL_PREFIX);
        return String.format("/* %s */", prefix);
    }

    protected Schema processDorisSchema(DorisReaderPartition partition) throws Exception {
        Schema processedSchema = new Schema();
        Schema tableSchema = frontendClient.getTableSchema(config.getTableIdentifierParts());
        Map<String, Field> fieldTypeMap = tableSchema.getProperties().stream()
                .collect(Collectors.toMap(Field::getName, Function.identity()));
        String[] readColumns = partition.getReadColumns();
        List<Field> newFieldList = new ArrayList<>();
        for (String readColumn : readColumns) {
            if (!fieldTypeMap.containsKey(readColumn) && readColumn.contains(" AS ")) {
                int asIdx = readColumn.indexOf(" AS ");
                String realColumn = readColumn.substring(asIdx + 4).trim().replaceAll("`", "");
                if (fieldTypeMap.containsKey(realColumn)
                        && ("BITMAP".equalsIgnoreCase(fieldTypeMap.get(realColumn).getType())
                        || "HLL".equalsIgnoreCase(fieldTypeMap.get(realColumn).getType()))) {
                    newFieldList.add(new Field(realColumn, TPrimitiveType.VARCHAR.name(), null, 0, 0, null));
                }
            } else {
                String colName = readColumn.trim().replaceAll("`", "");
                if ("JSON".equalsIgnoreCase(fieldTypeMap.get(colName).getType())) {
                    newFieldList.add(new Field(colName, TPrimitiveType.JSONB.name(), null, 0, 0, null));
                } else {
                    newFieldList.add(fieldTypeMap.get(colName));
                }
            }
        }
        processedSchema.setProperties(newFieldList);
        return processedSchema;
    }

}
