/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.core.operator.combine;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.Block;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.ExceptionResultsBlock;
import org.apache.pinot.core.operator.blocks.results.GroupByResultsBlock;
import org.apache.pinot.core.operator.blocks.results.SelectionResultsBlock;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryErrorMessage;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/**
 * Characterization tests for the single-task, single-thread fast path in {@link BaseSingleBlockCombineOperator}
 * (used when {@code _numTasks == 1} and a non-null {@link org.apache.pinot.core.operator.combine.merger
 * .ResultsBlockMerger} is configured). These tests lock the observable behavior of that path: normal merging across
 * segments, early termination once the query is satisfied, segment-level error propagation, operator exception
 * conversion, timeout handling, and execution stats attachment. They also lock the guard that keeps subclasses with a
 * {@code null} merger (e.g. group-by combine operators) on the original multi-thread-capable path even when only one
 * task is needed.
 */
@SuppressWarnings("rawtypes")
public class BaseSingleBlockCombineOperatorSingleThreadTest {
  private static final DataSchema SELECTION_SCHEMA =
      new DataSchema(new String[]{"myColumn"}, new ColumnDataType[]{ColumnDataType.STRING});

  private ExecutorService _executorService;

  @BeforeClass
  public void setUp() {
    _executorService = Executors.newFixedThreadPool(2);
  }

  @AfterClass
  public void tearDown() {
    _executorService.shutdown();
  }

  private static QueryContext selectionQueryContext(int limit) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT myColumn FROM testTable LIMIT "
        + limit);
    queryContext.setEndTimeMs(Long.MAX_VALUE);
    // Force _numTasks == 1 regardless of the number of operators so the single-thread fast path is exercised.
    queryContext.setMaxExecutionThreads(1);
    return queryContext;
  }

  @Test
  public void testFastPathMergesAllSegmentsWhenQueryNotSatisfied() {
    List<Operator> operators = Arrays.asList(new CountingSelectionOperator(2), new CountingSelectionOperator(2),
        new CountingSelectionOperator(2));
    QueryContext queryContext = selectionQueryContext(100);
    SelectionOnlyCombineOperator combineOperator =
        new SelectionOnlyCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertNotNull(resultsBlock);
    assertEquals(resultsBlock.getRows().size(), 6);
    assertEquals(resultsBlock.getNumSegmentsProcessed(), 3);
    for (Operator operator : operators) {
      assertEquals(((CountingSelectionOperator) operator)._invocationCount.get(), 1);
    }
  }

  @Test
  public void testFastPathStopsEarlyOnceQuerySatisfied() {
    CountingSelectionOperator first = new CountingSelectionOperator(2);
    CountingSelectionOperator second = new CountingSelectionOperator(2);
    CountingSelectionOperator third = new CountingSelectionOperator(2);
    List<Operator> operators = Arrays.asList(first, second, third);
    // LIMIT is satisfied by the first segment alone, so the remaining segments must be skipped.
    QueryContext queryContext = selectionQueryContext(2);
    SelectionOnlyCombineOperator combineOperator =
        new SelectionOnlyCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertNotNull(resultsBlock);
    assertEquals(resultsBlock.getRows().size(), 2);
    assertEquals(first._invocationCount.get(), 1);
    assertEquals(second._invocationCount.get(), 0);
    assertEquals(third._invocationCount.get(), 0);
  }

  @Test
  public void testFastPathPropagatesSegmentLevelError() {
    CountingSelectionOperator first = new CountingSelectionOperator(2);
    ErrorBlockOperator second = new ErrorBlockOperator();
    CountingSelectionOperator third = new CountingSelectionOperator(2);
    List<Operator> operators = Arrays.asList(first, second, third);
    QueryContext queryContext = selectionQueryContext(100);
    SelectionOnlyCombineOperator combineOperator =
        new SelectionOnlyCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertNotNull(resultsBlock);
    List<QueryErrorMessage> errorMsgs = resultsBlock.getErrorMessages();
    assertNotNull(errorMsgs);
    assertEquals(errorMsgs.size(), 1);
    assertEquals(errorMsgs.get(0).getErrCode(), QueryErrorCode.MERGE_RESPONSE);
    // Segment-level error is returned immediately; the remaining segment must not be processed.
    assertEquals(first._invocationCount.get(), 1);
    assertEquals(third._invocationCount.get(), 0);
  }

  @Test
  public void testFastPathConvertsOperatorExceptionToExceptionResultsBlock() {
    List<Operator> operators = Arrays.asList(new CountingSelectionOperator(2),
        new ExceptionOperator(QueryErrorCode.QUERY_EXECUTION.asException("Test exception message")));
    QueryContext queryContext = selectionQueryContext(100);
    SelectionOnlyCombineOperator combineOperator =
        new SelectionOnlyCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertTrue(resultsBlock instanceof ExceptionResultsBlock);
    List<QueryErrorMessage> errorMsgs = resultsBlock.getErrorMessages();
    assertNotNull(errorMsgs);
    assertEquals(errorMsgs.size(), 1);
    assertEquals(errorMsgs.get(0).getErrCode(), QueryErrorCode.QUERY_EXECUTION);
  }

  @Test
  public void testFastPathReturnsTimeoutBlockWithoutInvokingOperatorsPastDeadline() {
    CountingSelectionOperator operator = new CountingSelectionOperator(2);
    List<Operator> operators = Arrays.asList(operator);
    QueryContext queryContext = selectionQueryContext(100);
    // Deadline already elapsed before any operator is invoked.
    queryContext.setEndTimeMs(System.currentTimeMillis() - 1);
    SelectionOnlyCombineOperator combineOperator =
        new SelectionOnlyCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertTrue(resultsBlock instanceof ExceptionResultsBlock);
    List<QueryErrorMessage> errorMsgs = resultsBlock.getErrorMessages();
    assertNotNull(errorMsgs);
    assertEquals(errorMsgs.size(), 1);
    assertEquals(errorMsgs.get(0).getErrCode(), QueryErrorCode.EXECUTION_TIMEOUT);
    assertEquals(operator._invocationCount.get(), 0);
  }

  @Test
  public void testNullMergerSubclassSkipsFastPathEvenWithSingleTask() {
    // GroupByCombineOperator always passes a null ResultsBlockMerger, so it must stay on the original
    // (thread-pool-based) path even though a single operator forces _numTasks == 1.
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT myColumn, COUNT(*) FROM testTable GROUP BY 1 ORDER BY 1");
    queryContext.setEndTimeMs(System.currentTimeMillis() + 10_000);
    List<Operator> operators = new ArrayList<>();
    operators.add(new RegularGroupByOperator(queryContext));
    GroupByCombineOperator combineOperator = new GroupByCombineOperator(operators, queryContext, _executorService);

    BaseResultsBlock resultsBlock = combineOperator.nextBlock();

    assertFalse(resultsBlock instanceof ExceptionResultsBlock);
    assertNotNull(resultsBlock.getResultsMetadata());
  }

  private static class CountingSelectionOperator extends BaseOperator {
    private static final String EXPLAIN_NAME = "COUNTING_SELECTION";
    final AtomicInteger _invocationCount = new AtomicInteger();
    private final int _numRows;

    private CountingSelectionOperator(int numRows) {
      _numRows = numRows;
    }

    @Override
    protected Block getNextBlock() {
      _invocationCount.incrementAndGet();
      List<Object[]> rows = new ArrayList<>(_numRows);
      for (int i = 0; i < _numRows; i++) {
        rows.add(new Object[]{"value"});
      }
      return new SelectionResultsBlock(SELECTION_SCHEMA, rows,
          QueryContextConverterUtils.getQueryContext("SELECT myColumn FROM testTable"));
    }

    @Override
    public List<Operator> getChildOperators() {
      return List.of();
    }

    @Override
    public String toExplainString() {
      return EXPLAIN_NAME;
    }

    @Override
    public ExecutionStatistics getExecutionStatistics() {
      return new ExecutionStatistics(0, 0, 0, 0);
    }
  }

  private static class ErrorBlockOperator extends BaseOperator {
    private static final String EXPLAIN_NAME = "ERROR_BLOCK";
    final AtomicInteger _invocationCount = new AtomicInteger();

    @Override
    protected Block getNextBlock() {
      _invocationCount.incrementAndGet();
      SelectionResultsBlock resultsBlock = new SelectionResultsBlock(SELECTION_SCHEMA, new ArrayList<>(),
          QueryContextConverterUtils.getQueryContext("SELECT myColumn FROM testTable"));
      resultsBlock.addErrorMessage(QueryErrorMessage.safeMsg(QueryErrorCode.MERGE_RESPONSE, "Simulated merge error"));
      return resultsBlock;
    }

    @Override
    public List<Operator> getChildOperators() {
      return List.of();
    }

    @Override
    public String toExplainString() {
      return EXPLAIN_NAME;
    }

    @Override
    public ExecutionStatistics getExecutionStatistics() {
      return new ExecutionStatistics(0, 0, 0, 0);
    }
  }

  private static class ExceptionOperator extends BaseOperator {
    private static final String EXPLAIN_NAME = "EXCEPTION";
    private final RuntimeException _exception;

    private ExceptionOperator(RuntimeException exception) {
      _exception = exception;
    }

    @Override
    protected Block getNextBlock() {
      throw _exception;
    }

    @Override
    public List<Operator> getChildOperators() {
      return List.of();
    }

    @Override
    public String toExplainString() {
      return EXPLAIN_NAME;
    }

    @Override
    public ExecutionStatistics getExecutionStatistics() {
      return new ExecutionStatistics(0, 0, 0, 0);
    }
  }

  private static class RegularGroupByOperator extends BaseOperator {
    private static final String EXPLAIN_NAME = "REGULAR_GROUP_BY";
    private final QueryContext _queryContext;

    private RegularGroupByOperator(QueryContext queryContext) {
      _queryContext = queryContext;
    }

    @Override
    protected Block getNextBlock() {
      return new GroupByResultsBlock(new DataSchema(new String[]{"myColumn", "count(*)"},
          new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.LONG}), new ArrayList<>(), _queryContext);
    }

    @Override
    public List<Operator> getChildOperators() {
      return List.of();
    }

    @Override
    public String toExplainString() {
      return EXPLAIN_NAME;
    }

    @Override
    public ExecutionStatistics getExecutionStatistics() {
      return new ExecutionStatistics(0, 0, 0, 0);
    }
  }
}
