/* Sample rows standing in for the Oracle pass-through results that
   prog_4_report_daily.sas builds in WORK. */
data work.sent_daily_sms;
  length channel_cd push_category sms_category tpl_cd $12;
  input create_dttm :datetime20. channel_cd $ push_category $ sms_category $ tpl_cd $ cnt_by_segment cnt_all;
  format create_dttm datetime20.;
  datalines;
06DEC2026:09:15:00 NTF X-SELL CASH TPL_01 12000 20500
06DEC2026:09:15:00 NTF X-SELL REFIN TPL_02 5500 20500
06DEC2026:09:15:00 NTF WALKIN CASH TPL_03 3000 20500
;
run;

data work.upload_tlm;
  length channel_cd tlm_name_wf $20;
  input create_dttm :datetime20. channel_cd $ tlm_id_wf tlm_name_wf $ cnt_4_flow cnt_all;
  format create_dttm datetime20.;
  datalines;
06DEC2026:08:40:00 TLM_OUT 101 Flow_A 4200 6500
06DEC2026:08:40:00 TLM_OUT 102 Flow_B 2300 6500
;
run;

data work.upload_tlo;
  length channel_cd tlm_name_wf $20;
  input create_dttm :datetime20. channel_cd $ tlm_id_wf tlm_name_wf $ cnt_id_flow;
  format create_dttm datetime20.;
  datalines;
06DEC2026:08:50:00 TLO_OUT 201 Outsource_A 1800
06DEC2026:08:50:00 TLO_OUT 202 Outsource_B 950
;
run;

data work.upload_vb;
  length channel_cd tlm_name_wf $20;
  input create_dttm :datetime20. channel_cd $ tlm_id_wf tlm_name_wf $ cnt_4_flow cnt_all;
  format create_dttm datetime20.;
  datalines;
06DEC2026:09:00:00 VB_OUT 301 Bot_A 700 1100
06DEC2026:09:00:00 VB_OUT 302 Bot_B 400 1100
;
run;

title;
proc report data=work.sent_daily_sms nowd
	style(report)={bordercolor=black borderstyle=solid borderwidth=1pt cellpadding=5pt cellspacing=0pt}
	style(header)={background=gray foreground=black font_face=Arial}
	style(column)={background=white foreground=black };
	title "DAILY SENT SMS";
	column 
	   create_dttm
       channel_cd
       push_category
       sms_category
       tpl_cd
       cnt_by_segment
       cnt_all;
	define cnt_offers / order order=internal format=commax10.0 descending;
	define cnt_pasticipants / order order=internal format=commax10.0 descending;
run;





proc report data=work.upload_tlm nowd
	style(report)={bordercolor=black borderstyle=solid borderwidth=1pt cellpadding=5pt cellspacing=0pt}
	style(header)={background=gray foreground=black font_face=Arial}
	style(column)={background=white foreground=black };
	title "REPORT OF UPLOAD FOR TLM";
	column 
  		create_dttm
  		channel_cd
  		tlm_id_wf
  		tlm_name_wf
  		cnt_4_flow 
  		cnt_all;
	define cnt_offers / order order=internal format=commax10.0 descending;
	define cnt_pasticipants / order order=internal format=commax10.0 descending;
run;




proc report data=work.upload_tlo nowd
	style(report)={bordercolor=black borderstyle=solid borderwidth=1pt cellpadding=5pt cellspacing=0pt}
	style(header)={background=gray foreground=black font_face=Arial}
	style(column)={background=white foreground=black };
	title "REPORT OF UPLOAD FOR TLO";
	column 
  		create_dttm
  		channel_cd
  		tlm_id_wf
  		tlm_name_wf
  		cnt_id_flow;
	define cnt_offers / order order=internal format=commax10.0 descending;
	define cnt_pasticipants / order order=internal format=commax10.0 descending;
run;




proc report data=work.upload_vb nowd
	style(report)={bordercolor=black borderstyle=solid borderwidth=1pt cellpadding=5pt cellspacing=0pt}
	style(header)={background=gray foreground=black font_face=Arial}
	style(column)={background=white foreground=black };
	title "REPORT OF UPLOAD FOR VOICE BOT";
	column 
  		create_dttm
  		channel_cd
  		tlm_id_wf
  		tlm_name_wf
  		cnt_4_flow
  		cnt_all;
	define cnt_offers / order order=internal format=commax10.0 descending;
	define cnt_pasticipants / order order=internal format=commax10.0 descending;
run;



