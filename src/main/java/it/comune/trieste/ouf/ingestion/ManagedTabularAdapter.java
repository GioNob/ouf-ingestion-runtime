package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.AdapterSpi.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.commons.csv.*;
import org.apache.poi.ss.usermodel.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

/** INTERNAL_MANAGED CSV/XLSX adapter. It never evaluates spreadsheet formulas. */
public final class ManagedTabularAdapter implements AdapterSpi {
  private final RuntimePorts.ManagedObjectPort objects;
  private enum CsvMode { HISTORICAL, V2 }
  private final CsvMode csvMode;
  private final JsonNode rowGroups;
  public ManagedTabularAdapter(RuntimePorts.ManagedObjectPort objects){this(objects,CsvMode.HISTORICAL,null);}
  static ManagedTabularAdapter csvV2(RuntimePorts.ManagedObjectPort objects){
    return csvV2(objects,null);
  }
  static ManagedTabularAdapter csvV2(RuntimePorts.ManagedObjectPort objects,JsonNode rowGroups){
    return new ManagedTabularAdapter(objects,CsvMode.V2,rowGroups);
  }
  private ManagedTabularAdapter(RuntimePorts.ManagedObjectPort objects,CsvMode mode,JsonNode rowGroups){
    this.objects=Objects.requireNonNull(objects);
    this.csvMode=mode;
    this.rowGroups=rowGroups;
  }

  /**
   * Single delivery projects the record down to bytes, losing the distinction between an unreadable
   * record and a readable one with no included value. Observe the cursor only during that synchronous
   * call (including the separate forecast). No grant or observer is retained by a cached cursor.
   */
  static final class Reading {
    private static final ThreadLocal<Reading> ACTIVE=new ThreadLocal<>();
    final MappingPlan plan;
    final JsonNode asset;
    private JsonNode relations;
    JsonNode relations(){return relations;}
    private final BitSet unreadable=new BitSet();
    private final int start;
    private int end;
    Reading(MappingPlan plan,JsonNode asset,int start){
      this.plan=plan;
      this.asset=asset;
      this.start=end=start;
      LotJson.require(asset.required("fileHash").equals(plan.source.at("/observed/fileHash"))
          && asset.required("unitProfileRef").equals(plan.source.required("unitProfileRef"))
          && asset.required("rowGroups").size()==plan.source.at("/observed/rowCount").intValue());
    }
    <T> T run(java.util.function.Supplier<T> action){
      if(ACTIVE.get()!=null)throw new CsvKeys.Difference();
      ACTIVE.set(this);
      try{return action.get();}finally{ACTIVE.remove();}
    }
    static Reading current(MappingPlan plan){
      var reading=ACTIVE.get();
      return reading!=null && reading.plan==plan?reading:null;
    }
    private void observe(ExecutionBundle bundle,SourceRecord record){
      if(!plan.execution.equals(bundle) || record.ordinal()!=end+1L)
        throw new CsvKeys.Difference();
      if(ManagedTabularAdapter.unreadable(record))unreadable.set(end-start);
      end++;
    }
    boolean unreadable(int ordinal){
      if(ordinal<start || ordinal>=end)throw new CsvKeys.Difference();
      return unreadable.get(ordinal-start);
    }
    int last(){return end-1;}
  }
  public String adapterId(){return "managed-tabular-v1";}
  public Set<String> acquisitionModes(){return Set.of("INTERNAL_MANAGED_CSV","INTERNAL_MANAGED_XLSX");}
  public Compatibility compatibility(){return new Compatibility("1.0.0","1.0.0");}

  public RecordCursor open(ExecutionBundle bundle,Checkpoint checkpoint){
    Map<String,Object> c=bundle.configuration();
    long expectedSize=number(c,"expectedSize",1,FileReadSettings.CEILING);
    String expectedHash=required(c,"expectedHash");
    byte[] bytes=objects.read(bundle.bindingRef(),expectedSize,expectedHash);
    if(bytes.length!=expectedSize) throw error("ING_MANAGED_SIZE_MISMATCH",ErrorClass.DATA);
    Limits limits=new Limits((int)number(c,"maxRows",1,1_000_000),(int)number(c,"maxColumns",1,10_000),(int)number(c,"maxCellChars",1,1_000_000));
    List<String> keys=strings(c.get("identityFields"));
    long resume=checkpoint==null||checkpoint.value().isEmpty()?0:number(checkpoint.value(),"ordinal",0,Integer.MAX_VALUE);
    if("INTERNAL_MANAGED_CSV".equals(bundle.acquisitionMode()))return csvCursor(bundle,bytes,keys,limits,resume);
    List<SourceRecord> rows=switch(bundle.acquisitionMode()){
      case "INTERNAL_MANAGED_XLSX" -> xlsx(bundle,bytes,keys,limits,required(c,"sheet"));
      default -> throw error("ING_MANAGED_MODE_UNSUPPORTED",ErrorClass.CONFIGURATION);
    };
    if(resume>rows.size()) throw error("ING_CHECKPOINT_OUT_OF_RANGE",ErrorClass.CONFIGURATION);
    return new Cursor(rows,(int)resume);
  }

  // Validate every input row before yielding any record, preserving the prior
  // all-file admission behavior without retaining the full table in the heap.
  private RecordCursor csvCursor(ExecutionBundle b,byte[] bytes,List<String> keys,Limits limits,long resume){
    var evidenceFields=Set.copyOf(RowProvenance.compile(b.configuration()).fields().values());
    var reading=csvMode==CsvMode.V2?Reading.ACTIVE.get():null;
    var labels=reading==null?null:reading.asset.required("rowGroups");
    var judgment=reading==null?null:reading.plan.csvKeys(reading.asset);
    // Lot identity comes from the approved group. The adapter only addresses file ordinals.
    if(reading!=null)keys=List.of();
    long count=0;Set<String> ids=new HashSet<>();
    try(CSVParser parser=csvParser(b,bytes,limits)){
      int headers=parser.getHeaderNames().size();
      var records=parser.iterator();
      CSVRecord record;
      while((record=nextRecord(records,headers))!=null){
        if(count>=limits.rows)throw error("ING_MANAGED_TOO_MANY_ROWS",ErrorClass.DATA);
        SourceRecord row=csvRecord(b,record,headers,keys,limits,evidenceFields,count+1);
        if(judgment!=null){
          int i=Math.toIntExact(count);
          if(i>=labels.size())throw new CsvKeys.Difference();
          var selected=MappingInput.selected(reading.plan.fields.keySet(),row.payload());
          if(!LotJson.digest(selected).equals(reading.asset.path("rowHashes").path(i).textValue()))
            throw new CsvKeys.Difference();
          String problem=unreadable(row)?(record.size()<headers || !emptyFrom(record,headers)
              ?"!COLUMN_COUNT":"!HEADER_REPEATED"):null;
          var cells=LotJson.obj();
          record.toMap().forEach((field,value)->cells.put(field,"".equals(value) || value.length()>limits.cellChars?null:value));
          judgment.add(i,cells,problem,labels.get(i).textValue());
        }else if(!ids.add(row.sourceObjectId()))throw error("ING_MANAGED_DUPLICATE_IDENTITY",ErrorClass.DATA);
        count++;
      }
    }catch(CsvKeys.Difference | AdapterException e){throw e;}
    catch(IOException|RuntimeException e){
      if(judgment!=null)throw new LotRuntime.Transient(null);
      throw error("ING_MANAGED_CSV_INVALID",ErrorClass.DATA);
    }
    if(judgment!=null){
      var result=judgment.finish();
      result.verify(labels);
      reading.relations=result.relations();
    }
    if(resume>count)throw error("ING_CHECKPOINT_OUT_OF_RANGE",ErrorClass.CONFIGURATION);
    return new CsvCursor(b,bytes,keys,limits,evidenceFields,resume);
  }

  private CSVParser csvParser(ExecutionBundle b,byte[] bytes,Limits limits){
    Object rawDelimiter=b.configuration().getOrDefault("csvDelimiter",",");
    if(!(rawDelimiter instanceof String delimiter)||!Set.of(",",";").contains(delimiter))
      throw error("ING_MANAGED_CSV_DIALECT_INVALID",ErrorClass.CONFIGURATION);
    int start=bytes.length>=3&&(bytes[0]&0xff)==0xef&&(bytes[1]&0xff)==0xbb&&(bytes[2]&0xff)==0xbf?3:0;
    try{
      CSVFormat format=CSVFormat.RFC4180.builder().setDelimiter(delimiter.charAt(0))
          // Only the lexer can distinguish a physical blank from a quoted empty cell.
          .setIgnoreEmptyLines(csvMode==CsvMode.V2)
          .setHeader().setSkipHeaderRecord(true).setDuplicateHeaderMode(DuplicateHeaderMode.DISALLOW).get();
      CSVParser parser=format.parse(new InputStreamReader(new ByteArrayInputStream(bytes,start,bytes.length-start),StandardCharsets.UTF_8));
      if(parser.getHeaderNames().isEmpty()||parser.getHeaderNames().size()>limits.columns){
        parser.close();throw error("ING_MANAGED_TOO_MANY_COLUMNS",ErrorClass.DATA);
      }
      return parser;
    }catch(AdapterException e){throw e;}catch(IOException|IllegalArgumentException e){throw error("ING_MANAGED_CSV_INVALID",ErrorClass.DATA);}
  }

  // Admission, replay of the checkpoint prefix and delivery count the same records.
  private CSVRecord nextRecord(Iterator<CSVRecord> records,int headers){
    while(records.hasNext()){
      var record=records.next();
      if(csvMode==CsvMode.HISTORICAL)return record;
      if(headers>1 && emptyFrom(record,0))continue;
      return record;
    }
    return null;
  }
  private static boolean emptyFrom(CSVRecord record,int start){
    for(int i=start;i<record.size();i++)if(!CellWhitespace.trim(record.get(i)).isEmpty())return false;
    return true;
  }
  private static boolean unreadable(CSVRecord record,int headers){
    if(record.size()<headers || !emptyFrom(record,headers))return true;
    if(headers<2)return false;
    var names=record.getParser().getHeaderNames();
    for(int i=0;i<headers;i++)
      if(!CellWhitespace.trim(record.get(i)).equals(CellWhitespace.trim(names.get(i))))return false;
    return true;
  }
  static boolean unreadable(SourceRecord record){
    return Boolean.TRUE.equals(record.provenance().get("unreadable"));
  }

  private SourceRecord csvRecord(ExecutionBundle b,CSVRecord record,int headers,List<String> keys,Limits limits,Set<String> evidenceFields,long ordinal){
    if(csvMode==CsvMode.HISTORICAL && (record.size()>headers||record.size()>limits.columns))
      throw error("ING_MANAGED_TOO_MANY_COLUMNS",ErrorClass.DATA);
    Map<String,Object> row=new LinkedHashMap<>();
    boolean unreadable=csvMode==CsvMode.V2 && unreadable(record,headers);
    if(unreadable)record.getParser().getHeaderNames().forEach(k->row.put(k,""));
    else record.toMap().forEach((k,v)->row.put(k,csvMode==CsvMode.V2 || evidenceFields.contains(k)?evidenceText(v,limits):checked(v,limits)));
    if(csvMode==CsvMode.HISTORICAL)ordinal=record.getRecordNumber();
    if(csvMode==CsvMode.V2 && !keys.isEmpty()){
      var reading=Reading.ACTIVE.get();
      var labels=reading==null?rowGroups:reading.asset.required("rowGroups");
      if(keys.stream().anyMatch(k->row.get(k) instanceof Map))unreadable=true;
      if(unreadable || labels!=null && MappingAuthority.csvCode(labels.required(Math.toIntExact(ordinal-1)).asText()))
        keys=List.of(); // Only incoming records take part in the configured identity check.
    }
    String id=ManagedIdentity.sourceObjectId(b.sourceId(),required(b.configuration(),"expectedHash"),"csv",ordinal,row,keys,
        csvMode==CsvMode.V2?CellWhitespace::trim:String::strip);
    if(unreadable)return new SourceRecord(id,ordinal,row,Map.of("managedObjectRef",b.bindingRef(),"sheet","csv",
        "rowOrdinal",ordinal,"unreadable",true));
    return new SourceRecord(id,ordinal,row,Map.of("managedObjectRef",b.bindingRef(),"sheet","csv","rowOrdinal",ordinal));
  }

  private final class CsvCursor implements RecordCursor{
    private final CSVParser parser;private final Iterator<CSVRecord> records;
    private final ExecutionBundle bundle;private final List<String> keys;private final Limits limits;
    private final Set<String> evidenceFields;
    private final int headers;private long position;private boolean closed;
    CsvCursor(ExecutionBundle b,byte[] bytes,List<String> keys,Limits limits,Set<String> evidenceFields,long resume){
      bundle=b;this.keys=keys;this.limits=limits;parser=csvParser(b,bytes,limits);
      this.evidenceFields=evidenceFields;
      records=parser.iterator();headers=parser.getHeaderNames().size();
      while(position<resume){nextRecord(records,headers);position++;}
    }
    public Optional<SourceRecord> next(){
      if(closed)return Optional.empty();
      var record=nextRecord(records,headers);
      if(record==null)return Optional.empty();
      SourceRecord row=csvRecord(bundle,record,headers,keys,limits,evidenceFields,position+1);position++;
      if(csvMode==CsvMode.V2){
        var reading=Reading.ACTIVE.get();
        if(reading!=null)reading.observe(bundle,row);
      }
      return Optional.of(row);
    }
    public Checkpoint checkpoint(){return new Checkpoint(Map.of("ordinal",(int)position));}
    public void close(){if(!closed){closed=true;try{parser.close();}catch(IOException e){throw error("ING_MANAGED_CSV_INVALID",ErrorClass.DATA);}}}
  }

  private List<SourceRecord> xlsx(ExecutionBundle b,byte[] bytes,List<String> keys,Limits limits,String sheetName){
    var evidence=RowProvenance.compile(b.configuration()).fields();
    String consultedOn=evidence.get(RowProvenance.Kind.CONSULTED_ON);
    try(var workbook=new XSSFWorkbook(new ByteArrayInputStream(bytes))){
      Sheet sheet=workbook.getSheet(sheetName); if(sheet==null)throw error("ING_MANAGED_SHEET_MISSING",ErrorClass.CONFIGURATION);
      Iterator<Row> it=sheet.rowIterator(); if(!it.hasNext())return List.of();
      List<String> headers=headers(it.next(),limits); List<SourceRecord> out=new ArrayList<>(); Set<String> ids=new HashSet<>();
      while(it.hasNext()){
        Row r=it.next(); Map<String,Object> row=new LinkedHashMap<>();
        for(int i=0;i<headers.size();i++){
          String field=headers.get(i);
          Cell value=r.getCell(i,Row.MissingCellPolicy.RETURN_BLANK_AS_NULL);
          row.put(field,evidence.containsValue(field)
              ? evidenceCell(value,limits,field.equals(consultedOn),workbook.isDate1904())
              : cell(value,limits));
        }
        append(b,out,ids,row,sheetName,r.getRowNum(),keys,limits);
      } return List.copyOf(out);
    }catch(AdapterException e){throw e;}catch(IOException|RuntimeException e){throw error("ING_MANAGED_XLSX_INVALID",ErrorClass.DATA);}
  }

  private static List<String> headers(Row row,Limits limits){
    if(row.getLastCellNum()<1||row.getLastCellNum()>limits.columns)throw error("ING_MANAGED_HEADER_INVALID",ErrorClass.DATA);
    List<String> h=new ArrayList<>();Set<String> unique=new HashSet<>();
    for(int i=0;i<row.getLastCellNum();i++){String v=String.valueOf(cell(row.getCell(i),limits)).strip();if(v.isEmpty()||!unique.add(v))throw error("ING_MANAGED_HEADER_INVALID",ErrorClass.DATA);h.add(v);}return h;
  }
  private static Object cell(Cell c,Limits limits){
    if(c==null)return null; if(c.getCellType()==CellType.FORMULA)throw error("ING_MANAGED_FORMULA_FORBIDDEN",ErrorClass.DATA);
    return switch(c.getCellType()){case STRING->checked(c.getStringCellValue(),limits);case NUMERIC->c.getNumericCellValue();case BOOLEAN->c.getBooleanCellValue();case BLANK->null;case ERROR->throw error("ING_MANAGED_CELL_ERROR",ErrorClass.DATA);default->checked(c.toString(),limits);};
  }
  private static Object evidenceCell(Cell cell,Limits limits,boolean date,boolean date1904){
    if(cell==null)return null;
    // Le formule non si leggono né si valutano. Il record conserva il riferimento al file originale.
    if(cell.getCellType()==CellType.FORMULA || cell.getCellType()==CellType.ERROR)
      return Map.of("cellType",cell.getCellType().name());
    if(cell.getCellType()==CellType.STRING)return evidenceText(cell.getStringCellValue(),limits);
    if(date && cell.getCellType()==CellType.NUMERIC && DateUtil.isCellDateFormatted(cell)){
      double serial=cell.getNumericCellValue();
      // Il giorno fittizio di Excel del 1900 e i valori con ora restano invalidi.
      if(serial==Math.floor(serial) && (date1904 || serial!=60) && serial<=2_958_465)
        return DateUtil.getLocalDateTime(serial,date1904).toLocalDate().toString();
    }
    return cell(cell,limits);
  }
  private static Object evidenceText(String value,Limits limits){
    // La validazione ROW scarta il valore. Il riferimento al file originale resta disponibile.
    return value.length()>limits.cellChars?Map.of("cellType","OVERSIZED_TEXT"):value;
  }
  private static String checked(String v,Limits l){if(v.length()>l.cellChars)throw error("ING_MANAGED_CELL_TOO_LARGE",ErrorClass.DATA);return v;}
  private static void append(ExecutionBundle b,List<SourceRecord> out,Set<String> ids,Map<String,Object> row,String sheet,long ordinal,List<String> keys,Limits limits){
    if(out.size()>=limits.rows)throw error("ING_MANAGED_TOO_MANY_ROWS",ErrorClass.DATA);
    String id=ManagedIdentity.sourceObjectId(b.sourceId(),required(b.configuration(),"expectedHash"),sheet,ordinal,row,keys);
    if(!ids.add(id))throw error("ING_MANAGED_DUPLICATE_IDENTITY",ErrorClass.DATA);
    out.add(new SourceRecord(id,ordinal,row,Map.of("managedObjectRef",b.bindingRef(),"sheet",sheet,"rowOrdinal",ordinal)));
  }
  private static String required(Map<String,Object> c,String k){Object v=c.get(k);if(v==null||String.valueOf(v).isBlank())throw error("ING_MANAGED_CONFIG_MISSING",ErrorClass.CONFIGURATION);return String.valueOf(v);}
  private static long number(Map<String,Object> c,String k,long min,long max){Object v=c.get(k);if(!(v instanceof Number n)||n.longValue()<min||n.longValue()>max)throw error("ING_MANAGED_CONFIG_INVALID",ErrorClass.CONFIGURATION);return n.longValue();}
  private static List<String> strings(Object v){if(v==null)return List.of();if(!(v instanceof Collection<?> x))throw error("ING_MANAGED_CONFIG_INVALID",ErrorClass.CONFIGURATION);return x.stream().map(String::valueOf).toList();}
  private static AdapterException error(String code,ErrorClass cls){return new AdapterException(code,cls,code);}
  private record Limits(int rows,int columns,int cellChars){}
  private static final class Cursor implements RecordCursor{private final List<SourceRecord> rows;private int position;Cursor(List<SourceRecord> rows,int position){this.rows=rows;this.position=position;}public Optional<SourceRecord> next(){return position<rows.size()?Optional.of(rows.get(position++)):Optional.empty();}public Checkpoint checkpoint(){return new Checkpoint(Map.of("ordinal",position));}public void close(){}}
}
