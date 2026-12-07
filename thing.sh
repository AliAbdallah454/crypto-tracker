  R=repos/AliAbdallah454/crypto-tracker
  gh api -X PUT $R/environments/production --input - <<EOF
  {"reviewers":[{"type":"User","id":$(gh api user --jq .id)}],
   "deployment_branch_policy":{"protected_branches":false,"custom_branch_policies":true}}
  EOF
  gh api -X POST $R/environments/production/deployment-branch-policies -f name=main -f type=branch
