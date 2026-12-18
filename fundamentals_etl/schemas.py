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
        "exchanges:array<string>,filings_json:string,sic_description:string,"
        "manifest_id:string"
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


# Silver/gold registries (plan Phase 2 / B4). Column lists match ddl/04_silver.sql
# and ddl/05_gold.sql so the "table missing" fallback never infers types from data.
SILVER_SCHEMAS: Dict[str, Tuple[Column, ...]] = {
    "silver.dim_company": _cols(
        "cik:bigint,ticker:string,share_class:string,name:string,sic:int,exchange:string,"
        "fiscal_year_end:string,reporting_currency:string,is_foreign_private_issuer:boolean,"
        "cover_shares:bigint,cover_shares_source:string,adr_ratio:string,is_active:boolean,"
        "valid_from:date,valid_to:date,sic_description:string,industry:string,"
        "public_float:double,description:string,website:string"
    ),
    "silver.fact_history": _cols(
        "cik:bigint,taxonomy:string,tag:string,unit:string,start_date:date,end_date:date,"
        "val:double,accn:string,form:string,filed:date,fy:int,fp:string,period_type:string,"
        "duration_days:int,is_amendment:boolean,superseded_by:string,source:string,manifest_id:string"
    ),
    "silver.fact_current": _cols(
        "cik:bigint,taxonomy:string,tag:string,unit:string,start_date:date,end_date:date,"
        "val:double,accn:string,form:string,filed:date,period_type:string,duration_days:int,"
        "ambiguity:string"
    ),
    "silver.period_index": _cols(
        "cik:bigint,period_end:date,period_type:string,duration_days:int,fiscal_year:int,"
        "fiscal_period:string,form:string,accn:string,filed:date,is_amendment:boolean,"
        "superseded_by:string"
    ),
    "silver.canonical_metric": _cols(
        "cik:bigint,period_end:date,metric:string,value:double,unit:string,"
        "metric_period_end:date,fiscal_year:int,fiscal_period:string,form:string,"
        "filed_date:date,accession_number:string,source_tag:string,is_derived:boolean,"
        "null_reason:string,attempted_tags:array<string>,scale:int,meta:string"
    ),
    "silver.insider_txn": _cols(
        "accession:string,issuer_cik:bigint,issuer:string,tx_code:string,tx_category:string,"
        "shares:double,price:double,value:double,implied_price:double,owner:string,"
        "position:string,transaction_date:date,filing_date:date,form_type:string,"
        "is_10b5_1:boolean,calendar_quarter:string,is_exercise_sell_pair:boolean,"
        "is_grant_sell_pair:boolean,price_outlier:boolean,shares_remaining:double,"
        "description:string,tx_label:string,source:string,data_as_of:date,is_gap_fill:boolean"
    ),
    "silver.holding_13f": _cols(
        "manager_cik:string,manager_name:string,report_period:date,filing_date:date,"
        "cusip:string,title_of_class:string,shares:double,value_usd:double,value_scale:string,"
        "put_call:string,issuer_cik:bigint,source:string,data_as_of:date,is_gap_fill:boolean,"
        "is_provisional:boolean"
    ),
    "silver.filing_notes": _cols(
        "cik:bigint,period_end:date,accession:string,segments:string,debt_maturity:string,"
        "potential_dilution:string,narrative_flags:string,source:string,data_as_of:date,"
        "built_at:timestamp"
    ),
}

GOLD_SCHEMAS: Dict[str, Tuple[Column, ...]] = {
    "gold.metrics_latest_quarter": _cols(
        "ticker:string,cik:bigint,period_end:date,months_ytd:int,newer_than_annual:boolean,"
        "values_json:string"
    ),
    "gold.peer_comparison": _cols(
        "ticker:string,peer_set_version:string,metric:string,unit:string,peer_ticker:string,"
        "value:double,period_end:date"
    ),
    "gold.peer_baseline": _cols(
        "sic_group:string,metric:string,as_of:date,n:int,p10:double,p25:double,p50:double,"
        "p75:double,p90:double,version:string"
    ),
    "gold.insider_summary": _cols(
        "ticker:string,as_of:date,summary_json:string,open_market_json:string,window_json:string"
    ),
    "gold.inst_13f_summary": _cols(
        "ticker:string,as_of:date,signal_json:string,holders_json:string,flow_json:string,"
        "flow_sampling_json:string,fetch_stats_json:string,managers_json:string"
    ),
    "gold.checks": _cols("ticker:string,as_of:date,checks_json:string"),
    "gold.alerts": _cols("ticker:string,as_of:date,alerts_json:string"),
    "gold.valuation_basis": _cols("ticker:string,as_of:date,basis_json:string"),
    "gold.builder_inputs": _cols(
        "ticker:string,as_of:date,schema_version:string,ratios_json:string,growth_json:string,"
        "benchmarks_json:string,quarterly_json:string,insider_frame_json:string,"
        "inst_holders_json:string,inst_flow_json:string,inst_flow_sampling_json:string,"
        "peer_comp_json:string,peer_pct_json:string,checks_json:string,alerts_json:string,"
        "valuation_json:string,notes_json:string"
    ),
    "gold.fundamentals_doc": _cols(
        "ticker:string,schema_version:string,cik:bigint,as_of:date,latest_filing_date:date,"
        "built_at:timestamp,content_hash:string,builder_version:string,peer_set_version:string,"
        "config_version:string,envelope:string,sec_financials:string,ratios:string,"
        "insider:string,institutional:string,alerts:string"
    ),
}

REF_SCHEMAS: Dict[str, Tuple[Column, ...]] = {
    # Weekly SEC ticker <-> CIK <-> exchange index (SPEC 3.6).
    "ref.company_ticker": _cols(
        "cik:bigint,ticker:string,exchange:string,name:string,as_of:date,"
        "source:string,manifest_id:string"
    ),
    # OpenFIGI CUSIP cache (ddl/02_ref.sql).
    "ref.cusip_map": _cols(
        "cusip:string,ticker:string,cik:bigint,name:string,exchange:string,"
        "share_class:string,source:string,fetched_at:timestamp,confidence:double"
    ),
}

ALL_SCHEMAS: Dict[str, Tuple[Column, ...]] = {
    **BRONZE_SCHEMAS, **REF_SCHEMAS, **SILVER_SCHEMAS, **GOLD_SCHEMAS,
}


def _metrics_annual_cols() -> Tuple[Column, ...]:
    """gold.metrics_annual: 126 metric columns from the frozen inventory (not
    retyped). Lazy import keeps this module light at load time."""
    from fundamentals_etl.gold import GOLD_METRIC_COLUMNS

    env = ("ticker:string,cik:bigint,fy_label:string,period_end:date,"
           "form:string,filed:date,accession:string")
    return _cols(env + "," + ",".join(f"{m}:double" for m in GOLD_METRIC_COLUMNS))


def resolve_schema(table: str) -> Tuple[Column, ...]:
    """Explicit registry lookup across bronze/silver/gold; never infer."""
    if table in ALL_SCHEMAS:
        return ALL_SCHEMAS[table]
    if table == "gold.metrics_annual":
        return _metrics_annual_cols()
    raise KeyError(f"unknown table schema: {table}")


def columns(table: str) -> Tuple[Column, ...]:
    return resolve_schema(table)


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