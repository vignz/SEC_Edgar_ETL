"""Explicit bronze schemas.

No Spark schema inference is used. The column lists here match the Delta DDL
in ``ddl/03_bronze.sql``; ``to_spark_schema`` builds StructType lazily so the
parsers and tests remain usable without pyspark installed.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass(frozen=True)
class Column:
    name: str
    dtype: str  # string | bigint | int | double | date | timestamp | boolean | array<string>


def _cols(spec: str) -> Tuple[Column, ...]:
    """Parse ``name:type,name:type,...`` into Column objects."""
    out = []
    for part in spec.split(","):
        name, dtype = part.strip().split(":", 1)
        out.append(Column(name.strip(), dtype.strip()))
    return tuple(out)


BRONZE_SCHEMAS: Dict[str, Tuple[Column, ...]] = {
    "bronze.cf_fact": _cols(
        "cik:bigint,taxonomy:string,tag:string,unit:string,start_date:date,"
        "end_date:date,val:double,decimals:int,accn:string,fy:int,fp:string,"
        "form:string,filed:date,frame:string,source_file:string,manifest_id:string"
    ),
    "bronze.submissions": _cols(
        "cik:bigint,name:string,sic:int,fye:string,tickers:array<string>,"
        "exchanges:array<string>,filings_json:string,manifest_id:string"
    ),
    "bronze.filing": _cols(
        "cik:bigint,accession:string,form:string,filing_date:date,"
        "report_date:date,primary_document:string,is_xbrl:boolean,manifest_id:string"
    ),
    "bronze.fsds_sub": _cols(
        "adsh:string,cik:bigint,name:string,sic:int,fye:string,form:string,"
        "period:date,fy:int,fp:string,filed:date,accepted:timestamp,prevrpt:int,"
        "detail:int,instance:string,manifest_id:string"
    ),
    "bronze.fsds_pre": _cols(
        "adsh:string,report:int,line:int,stmt:string,inpth:int,rfile:string,"
        "tag:string,version:string,plabel:string,negating:int,manifest_id:string"
    ),
    "bronze.fsds_num": _cols(
        "adsh:string,tag:string,version:string,ddate:date,qtrs:int,uom:string,"
        "segments:string,coreg:string,value:double,footnote:string,manifest_id:string"
    ),
    "bronze.fsds_tag": _cols(
        "tag:string,version:string,custom:int,abstract:int,datatype:string,"
        "iord:string,crdr:string,tlabel:string,doc:string,manifest_id:string"
    ),
    "bronze.fsnds_sub": _cols(
        "adsh:string,cik:bigint,name:string,sic:int,fye:string,form:string,"
        "period:date,fy:int,fp:string,filed:date,accepted:timestamp,instance:string,"
        "pubfloatusd:double,floatdate:date,floataxis:string,floatmems:string,"
        "manifest_id:string"
    ),
    "bronze.fsnds_tag": _cols(
        "tag:string,version:string,custom:int,datatype:string,tlabel:string,"
        "doc:string,manifest_id:string"
    ),
    "bronze.fsnds_dim": _cols("dimhash:string,segments:string,segt:int,manifest_id:string"),
    "bronze.fsnds_num": _cols(
        "adsh:string,tag:string,version:string,ddate:date,qtrs:int,uom:string,"
        "dimh:string,iprx:int,value:double,footnote:string,footlen:int,dimn:int,"
        "coreg:string,durp:double,datp:double,dcml:int,manifest_id:string"
    ),
    "bronze.fsnds_txt": _cols(
        "adsh:string,tag:string,version:string,ddate:date,qtrs:int,iprx:int,"
        "lang:string,dcml:int,durp:double,datp:double,dimh:string,dimn:int,"
        "coreg:string,escaped:int,srclen:int,txtlen:int,footnote:string,"
        "footlen:int,context:string,value:string,manifest_id:string"
    ),
    "bronze.fsnds_ren": _cols(
        "adsh:string,report:int,rfile:string,menucat:string,shortname:string,"
        "longname:string,roleuri:string,parentroleuri:string,parentreport:int,"
        "ultparentrpt:int,manifest_id:string"
    ),
    "bronze.fsnds_pre": _cols(
        "adsh:string,report:int,line:int,stmt:string,inpth:int,tag:string,"
        "version:string,prole:string,plabel:string,negating:int,manifest_id:string"
    ),
    "bronze.fsnds_cal": _cols(
        "adsh:string,grp:int,arc:int,ptag:string,pversion:string,ctag:string,"
        "cversion:string,roleuri:string,parentroleuri:string,parentreport:int,"
        "ultparentrpt:int,manifest_id:string"
    ),
    "bronze.insider_submission": _cols(
        "accession:string,filing_date:date,period_of_report:date,document_type:string,"
        "issuer_cik:bigint,issuer_name:string,issuer_trading_symbol:string,"
        "aff10b5one:int,form4_trans_reported:int,manifest_id:string"
    ),
    "bronze.insider_owner": _cols(
        "accession:string,owner_cik:string,owner_name:string,owner_relationship:string,"
        "owner_title:string,manifest_id:string"
    ),
    "bronze.insider_nonderiv_trans": _cols(
        "accession:string,nonderiv_trans_sk:bigint,security_title:string,"
        "trans_date:date,trans_code:string,trans_shares:double,"
        "trans_priceper_share:double,trans_acquired_disp_cd:string,"
        "shares_owned_following:double,direct_indirect:string,"
        "nature_of_ownership:string,manifest_id:string"
    ),
    "bronze.insider_nonderiv_holding": _cols(
        "accession:string,nonderiv_holding_sk:bigint,security_title:string,"
        "shares_owned_following:double,direct_indirect:string,"
        "nature_of_ownership:string,manifest_id:string"
    ),
    "bronze.insider_deriv_trans": _cols(
        "accession:string,deriv_trans_sk:bigint,security_title:string,"
        "conv_exercise_price:double,trans_date:date,trans_code:string,"
        "trans_shares:double,trans_total_value:double,trans_priceper_share:double,"
        "trans_acquired_disp_cd:string,shares_owned_following:double,"
        "direct_indirect:string,nature_of_ownership:string,manifest_id:string"
    ),
    "bronze.insider_deriv_holding": _cols(
        "accession:string,deriv_holding_sk:bigint,security_title:string,"
        "conv_exercise_price:double,shares_owned_following:double,"
        "direct_indirect:string,nature_of_ownership:string,manifest_id:string"
    ),
    "bronze.f13_submission": _cols(
        "accession:string,filing_date:date,submission_type:string,manager_cik:bigint,"
        "period_of_report:date,manifest_id:string"
    ),
    "bronze.f13_coverpage": _cols(
        "accession:string,report_calendar_or_quarter:date,is_amendment:string,"
        "amendment_no:string,amendment_type:string,filing_manager_name:string,"
        "report_type:string,form13f_file_number:string,manifest_id:string"
    ),
    "bronze.f13_infotable": _cols(
        "accession:string,infotable_sk:bigint,name_of_issuer:string,title_of_class:string,"
        "cusip:string,figi:string,value:double,sshprnamt:double,sshprnamt_type:string,"
        "put_call:string,investment_discretion:string,other_manager:string,"
        "voting_auth_sole:double,voting_auth_shared:double,voting_auth_none:double,"
        "manifest_id:string"
    ),
    "bronze.f13_othermanager": _cols(
        "accession:string,othermanager_sk:bigint,manager_cik:bigint,"
        "form13f_file_number:string,crd_number:string,sec_file_number:string,"
        "name:string,manifest_id:string"
    ),
    "bronze.f13_summarypage": _cols(
        "accession:string,other_included_managers_count:int,table_entry_total:int,"
        "table_value_total:double,is_confidential_omitted:string,manifest_id:string"
    ),
}


def columns(table: str) -> Tuple[Column, ...]:
    return BRONZE_SCHEMAS[table]


def to_spark_schema(table: str):
    """Build an explicit StructType. Imports pyspark lazily."""
    from pyspark.sql import types as T

    mapping = {
        "string": T.StringType(),
        "bigint": T.LongType(),
        "int": T.IntegerType(),
        "double": T.DoubleType(),
        "date": T.DateType(),
        "timestamp": T.TimestampType(),
        "boolean": T.BooleanType(),
        "array<string>": T.ArrayType(T.StringType()),
    }
    return T.StructType(
        [T.StructField(c.name, mapping[c.dtype], True) for c in columns(table)]
    )