# 블로그 키워드 자동 수집 파이프라인 1단계

## 준비

1. Google Cloud Console에서 Google Sheets API와 Google Drive API를 활성화합니다.
2. 서비스 계정을 만들고 JSON 키를 다운로드합니다.
3. 대상 구글 시트를 서비스 계정 이메일에 공유합니다.
4. 필요한 패키지를 설치합니다.

```powershell
pip install -r requirements.txt
```

## 실행

```powershell
python blog_keyword_pipeline.py --credentials C:/경로/service_account.json
```

기본 구글 시트 ID는 코드에 이미 입력되어 있습니다.

## 로컬 CSV/Excel 대량 등록

`imports` 폴더에 CSV 또는 Excel 파일을 넣으면 파일명에 따라 아래 탭으로 들어갑니다.

- `대출`, `loan` 포함 파일: 대출관련
- `신장`, `정신`, `kidney`, `mental` 포함 파일: 신장정신
- `웰빙`, `건강`, `health`, `wellness` 포함 파일: 웰빙

인식 가능한 열 이름은 `메인 키워드`, `Title`, `keyword`, `키워드`, `질문`입니다.
