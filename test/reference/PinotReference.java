import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Executors;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.datatable.DataTableFactory;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2;
import org.apache.pinot.core.query.reduce.BrokerReduceService;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.transport.ServerRoutingInstance;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;

// Build a real segment, execute one server plan and reduce the result on the broker.
public class PinotReference {
  static ImmutableSegment segment(String out) throws Exception {
    var schema = new Schema.SchemaBuilder().setSchemaName("sales")
        .addSingleValueDimension("region", DataType.STRING)
        .addSingleValueDimension("device", DataType.STRING)
        .addSingleValueDimension("bucket", DataType.INT)
        .addMetric("price", DataType.INT).build();
    var tree = new StarTreeIndexConfig(List.of("region","device","bucket"), List.of(),
        List.of("COUNT__*","SUM__price","MIN__price","MAX__price"), null, 2);
    var table = new TableConfigBuilder(TableType.OFFLINE).setTableName("sales")
        .setInvertedIndexColumns(List.of("region"))
        .setRangeIndexColumns(List.of("price"))
        .setStarTreeIndexConfigs(List.of(tree)).build();
    var rows = new ArrayList<GenericRow>();
    for (int i = 0; i < 2000; i++) {
      var row = new GenericRow();
      row.putValue("region", "r" + i % 5);
      row.putValue("device", "d" + i % 3);
      row.putValue("bucket", i % 7);
      row.putValue("price", i * 17 % 101);
      rows.add(row);
    }
    var settings = new SegmentGeneratorConfig(table, schema);
    settings.setSegmentName("part");
    settings.setOutDir(out);
    var driver = new SegmentIndexCreationDriverImpl();
    driver.init(settings, new GenericRowRecordReader(rows));
    driver.build();
    return ImmutableSegmentLoader.load(new File(out, "part"), new IndexLoadingConfig(table, schema));
  }

  public static void main(String[] args) throws Exception {
    var index = segment(args[0]);
    var pool = Executors.newFixedThreadPool(2);
    var broker = new BrokerReduceService(new PinotConfiguration());
    var planner = new InstancePlanMakerImplV2();
    try {
      for (int i = 1; i < args.length; i++) {
        try (var thread = QueryThreadContext.openForSseTest()) {
          var request = CalciteSqlCompiler.compileToBrokerRequest(args[i]);
          var query = QueryContextConverterUtils.getQueryContext(request.getPinotQuery());
          query.setEndTimeMs(System.currentTimeMillis() + 30000);
          var plan = planner.makeInstancePlan(List.of(new SegmentContext(index)), query, pool);
          var response = plan.execute().toDataTable().toBytes();
          var pages = new HashMap<ServerRoutingInstance, DataTable>();
          pages.put(new ServerRoutingInstance("localhost", 1234, TableType.OFFLINE),
              DataTableFactory.getDataTable(response));
          var result = broker.reduceOnDataTable(request, request, pages, 30000L, BrokerMetrics.get());
          System.out.println("RESULT " + result.toJsonString());
        }
      }
    } finally {
      broker.shutDown();
      pool.shutdownNow();
      index.destroy();
    }
  }
}
