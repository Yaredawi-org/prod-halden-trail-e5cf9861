import sys
import json
import os
import hashlib
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional


class StateManager:
    def __init__(self, state_path: Optional[str] = None):
        self.state_path = Path(state_path) if state_path else None
        self.processed_events: set = set()
        self.pending_approvals: Dict[str, Dict] = {}
        self.completed_actions: Dict[str, Any] = {}
        self._load()

    def _load(self):
        if self.state_path and self.state_path.exists():
            try:
                with open(self.state_path, 'r') as f:
                    data = json.load(f)
                self.processed_events = set(data.get('processed_events', []))
                self.pending_approvals = data.get('pending_approvals', {})
                self.completed_actions = data.get('completed_actions', {})
            except Exception:
                pass

    def save(self):
        if not self.state_path:
            return
        data = {
            'processed_events': list(self.processed_events),
            'pending_approvals': self.pending_approvals,
            'completed_actions': self.completed_actions
        }
        tmp = self.state_path.with_suffix('.tmp')
        with open(tmp, 'w') as f:
            json.dump(data, f)
        tmp.replace(self.state_path)

    def is_processed(self, event_id: str) -> bool:
        return event_id in self.processed_events

    def mark_processed(self, event_id: str):
        self.processed_events.add(event_id)
        self.save()

    def add_pending_approval(self, approval_id: str, action: Dict):
        self.pending_approvals[approval_id] = action
        self.save()

    def get_pending_approval(self, approval_id: str) -> Optional[Dict]:
        return self.pending_approvals.get(approval_id)

    def remove_pending_approval(self, approval_id: str):
        if approval_id in self.pending_approvals:
            del self.pending_approvals[approval_id]
            self.save()

    def is_action_completed(self, action_key: str) -> bool:
        return action_key in self.completed_actions

    def mark_action_completed(self, action_key: str, result: Any):
        self.completed_actions[action_key] = result
        self.save()


class MoldApp:
    def __init__(self):
        self.mold_path = Path(__file__).resolve().parent / "mold.json"
        self.mold = self._load_mold()
        self.state = StateManager(os.environ.get('RUNTIME_STATE_PATH'))
        self.version = self.mold.get('version', 'v1')
        self.policy = self.mold.get('policy_params', {})
        self.services = {s['name']: s for s in self.mold.get('services', [])}

    def _load_mold(self) -> Dict:
        with open(self.mold_path, 'r') as f:
            return json.load(f)

    def _parse_virtual_now(self, virtual_now: str) -> datetime:
        try:
            return datetime.fromisoformat(virtual_now.replace('Z', '+00:00'))
        except Exception:
            return datetime.fromisoformat('2026-12-15T11:00:00+00:00')

    def _idempotency_key(self, *parts: str) -> str:
        content = '|'.join(parts)
        return hashlib.sha256(content.encode()).hexdigest()[:32]

    def _call_world(self, tool_name: str, arguments: Dict, idempotency_key: Optional[str] = None) -> Dict:
        if tool_name not in self.services:
            return {'error': f'Unknown tool: {tool_name}'}
        cid = str(uuid.uuid4())
        msg = {
            'id': cid,
            'method': 'world.call',
            'params': {
                'tool_name': tool_name,
                'arguments': arguments,
                'idempotency_key': idempotency_key
            }
        }
        sys.stdout.write(json.dumps(msg) + '\n')
        sys.stdout.flush()
        line = sys.stdin.readline()
        if not line:
            return {'error': 'No response from world'}
        try:
            resp = json.loads(line)
            if 'error' in resp:
                return {'error': resp['error']}
            return resp.get('result', {})
        except Exception as e:
            return {'error': str(e)}

    def _handle_ticket_created(self, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get('ticket_id')
        message = payload.get('message', '')
        if not ticket_id:
            return {'status': 'rejected', 'summary': 'Missing ticket_id (R1)'}
        
        event_id = f"ticket.created:{ticket_id}"
        if self.state.is_processed(event_id):
            return {'status': 'handled', 'summary': f'Duplicate ticket {ticket_id} ignored (R1, R4)'}
        
        self.state.mark_processed(event_id)
        
        if 'refund' in message.lower():
            return self._handle_refund_request(virtual_now, payload)
        elif 'hardware' in message.lower() or 'purchase' in message.lower():
            return self._handle_hardware_request(virtual_now, payload)
        elif 'loan' in message.lower() or 'borrow' in message.lower():
            return self._handle_loan_request(virtual_now, payload)
        
        return {'status': 'handled', 'summary': f'Ticket {ticket_id} acknowledged (R1)'}

    def _handle_refund_request(self, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get('ticket_id')
        amount = payload.get('amount', 0.0)
        category = payload.get('category', '')
        purchase_date_str = payload.get('purchase_date', '')
        
        vnow = self._parse_virtual_now(virtual_now)
        
        try:
            purchase_date = datetime.fromisoformat(purchase_date_str.replace('Z', '+00:00'))
        except Exception:
            purchase_date = vnow
        
        days_diff = (vnow - purchase_date).days
        
        standard_window = self.policy.get('standard_window_days', 14)
        late_window = self.policy.get('late_window_days', 60)
        defect_window = self.policy.get('defect_window_days', 365)
        approval_limit = self.policy.get('approval_limit_usd', 300.0)
        excluded_categories = self.policy.get('refund_product_categories_excluded', [])
        
        if category in excluded_categories:
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Refund not available for category: {category}. {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'excluded'))
            return {'status': 'handled', 'summary': f'Refund rejected: excluded category {category} (R1)'}
        
        if days_diff > defect_window:
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Refund window expired ({days_diff} days > {defect_window}). {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'expired'))
            return {'status': 'handled', 'summary': f'Refund rejected: outside defect window (R1)'}
        
        if amount > approval_limit:
            approval_key = self._idempotency_key('approval', ticket_id, str(amount))
            if self.state.is_action_completed(approval_key):
                return {'status': 'handled', 'summary': f'Refund approval already processed for {ticket_id} (R4)'}
            
            result = self._call_world('teamchat_request_approval', {
                'channel': self.policy.get('approval_channel', '#it-ops'),
                'message': f'Refund request {ticket_id}: ${amount:.2f} for {category} (purchased {days_diff} days ago). Approve?',
                'amount_usd': amount,
                'metadata': {'ticket_id': ticket_id, 'type': 'refund', 'amount': amount, 'category': category}
            }, approval_key)
            
            if 'error' not in result:
                approval_id = result.get('approval_id')
                if approval_id:
                    self.state.add_pending_approval(approval_id, {
                        'type': 'refund',
                        'ticket_id': ticket_id,
                        'amount': amount,
                        'category': category,
                        'approval_key': approval_key
                    })
                    self._call_world('helpdesk_note', {
                        'ticket_id': ticket_id,
                        'note': f'Refund approval requested (ID: {approval_id})'
                    }, self._idempotency_key('note', ticket_id, 'approval_requested'))
                    return {'status': 'deferred', 'summary': f'Refund ${amount:.2f} pending approval (R1, R2, R4)'}
            
            return {'status': 'rejected', 'summary': f'Failed to request approval (R1)'}
        
        self._call_world('helpdesk_reply', {
            'ticket_id': ticket_id,
            'message': f'Refund of ${amount:.2f} approved automatically. {self.policy.get("reply_signature", "")}'
        }, self._idempotency_key('reply', ticket_id, 'auto_approved'))
        
        self._call_world('helpdesk_set_status', {
            'ticket_id': ticket_id,
            'status': 'resolved'
        }, self._idempotency_key('status', ticket_id, 'resolved'))
        
        self.state.mark_action_completed(self._idempotency_key('approval', ticket_id, str(amount)), {'status': 'auto_approved'})
        return {'status': 'handled', 'summary': f'Refund ${amount:.2f} auto-approved (R1, R4)'}

    def _handle_hardware_request(self, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get('ticket_id')
        amount = payload.get('amount', 0.0)
        item = payload.get('item', 'hardware')
        
        hardware_limit = self.policy.get('hardware_approval_amount_usd', 300)
        
        if amount > hardware_limit:
            approval_key = self._idempotency_key('hw_approval', ticket_id, str(amount))
            if self.state.is_action_completed(approval_key):
                return {'status': 'handled', 'summary': f'Hardware approval already processed for {ticket_id} (R4)'}
            
            result = self._call_world('teamchat_request_approval', {
                'channel': self.policy.get('approval_channel', '#it-ops'),
                'message': f'Hardware purchase request {ticket_id}: {item} for ${amount:.2f}. Approve?',
                'amount_usd': amount,
                'metadata': {'ticket_id': ticket_id, 'type': 'hardware', 'amount': amount, 'item': item}
            }, approval_key)
            
            if 'error' not in result:
                approval_id = result.get('approval_id')
                if approval_id:
                    self.state.add_pending_approval(approval_id, {
                        'type': 'hardware',
                        'ticket_id': ticket_id,
                        'amount': amount,
                        'item': item,
                        'approval_key': approval_key
                    })
                    self._call_world('helpdesk_note', {
                        'ticket_id': ticket_id,
                        'note': f'Hardware approval requested (ID: {approval_id})'
                    }, self._idempotency_key('note', ticket_id, 'hw_approval_requested'))
                    return {'status': 'deferred', 'summary': f'Hardware ${amount:.2f} pending approval (R2, R4)'}
            
            return {'status': 'rejected', 'summary': f'Failed to request hardware approval (R2)'}
        
        self._call_world('helpdesk_reply', {
            'ticket_id': ticket_id,
            'message': f'Hardware request for {item} (${amount:.2f}) approved. {self.policy.get("reply_signature", "")}'
        }, self._idempotency_key('reply', ticket_id, 'hw_auto_approved'))
        
        self.state.mark_action_completed(approval_key, {'status': 'auto_approved'})
        return {'status': 'handled', 'summary': f'Hardware ${amount:.2f} auto-approved (R2, R4)'}

    def _handle_loan_request(self, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get('ticket_id')
        asset_id = payload.get('asset_id')
        user_id = payload.get('user_id')
        
        if not asset_id or not user_id:
            return {'status': 'rejected', 'summary': 'Missing asset_id or user_id for loan (R3)'}
        
        loan_key = self._idempotency_key('loan', asset_id, user_id)
        if self.state.is_action_completed(loan_key):
            return {'status': 'handled', 'summary': f'Loan already assigned for {asset_id} to {user_id} (R4)'}
        
        max_days = self.policy.get('loan_max_duration_days', 14)
        due_date = self._parse_virtual_now(virtual_now) + timedelta(days=max_days)
        
        result = self._call_world('assets_assign_loan', {
            'asset_id': asset_id,
            'user_id': user_id,
            'due_date': due_date.isoformat()
        }, loan_key)
        
        if 'error' not in result:
            self.state.mark_action_completed(loan_key, result)
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Loan assigned: {asset_id} due {due_date.date()}. {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'loan_assigned'))
            return {'status': 'handled', 'summary': f'Loan assigned for {asset_id} (R3, R4)'}
        
        return {'status': 'rejected', 'summary': f'Failed to assign loan (R3)'}

    def _handle_approval_decided(self, virtual_now: str, payload: Dict) -> Dict:
        approval_id = payload.get('approval_id')
        decision = payload.get('decision', '').lower()
        event_id = payload.get('event_id', f'approval.decided:{approval_id}')
        
        if self.state.is_processed(event_id):
            return {'status': 'handled', 'summary': f'Duplicate approval decision ignored (R4)'}
        
        self.state.mark_processed(event_id)
        
        pending = self.state.get_pending_approval(approval_id)
        if not pending:
            return {'status': 'rejected', 'summary': f'Unknown approval ID: {approval_id}'}
        
        self.state.remove_pending_approval(approval_id)
        
        if decision != 'approved':
            ticket_id = pending.get('ticket_id')
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Request denied. {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'denied'))
            self.state.mark_action_completed(pending['approval_key'], {'status': 'denied'})
            return {'status': 'handled', 'summary': f'Approval {approval_id} denied (R1, R2)'}
        
        ticket_id = pending.get('ticket_id')
        action_type = pending.get('type')
        
        if action_type == 'refund':
            amount = pending.get('amount', 0.0)
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Refund of ${amount:.2f} approved. {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'approved'))
            self._call_world('helpdesk_set_status', {
                'ticket_id': ticket_id,
                'status': 'resolved'
            }, self._idempotency_key('status', ticket_id, 'resolved'))
            self.state.mark_action_completed(pending['approval_key'], {'status': 'approved'})
            return {'status': 'handled', 'summary': f'Refund ${amount:.2f} approved via {approval_id} (R1, R2)'}
        
        elif action_type == 'hardware':
            amount = pending.get('amount', 0.0)
            item = pending.get('item', 'hardware')
            self._call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Hardware purchase approved: {item} (${amount:.2f}). {self.policy.get("reply_signature", "")}'
            }, self._idempotency_key('reply', ticket_id, 'hw_approved'))
            self.state.mark_action_completed(pending['approval_key'], {'status': 'approved'})
            return {'status': 'handled', 'summary': f'Hardware ${amount:.2f} approved via {approval_id} (R2)'}
        
        return {'status': 'handled', 'summary': f'Approval {approval_id} processed (R1, R2)'}

    def _handle_schedule_overdue_check(self, virtual_now: str, payload: Dict) -> Dict:
        vnow = self._parse_virtual_now(virtual_now)
        max_days = self.policy.get('loan_max_duration_days', 14)
        
        result = self._call_world('loans_list_active', {}, None)
        if 'error' in result:
            return {'status': 'rejected', 'summary': 'Failed to list active loans (R3)'}
        
        loans = result.get('loans', [])
        overdue_count = 0
        
        for loan in loans:
            due_date_str = loan.get('due_date', '')
            try:
                due_date = datetime.fromisoformat(due_date_str.replace('Z', '+00:00'))
                if vnow > due_date:
                    overdue_count += 1
                    asset_id = loan.get('asset_id', 'unknown')
                    user_id = loan.get('user_id', 'unknown')
                    days_overdue = (vnow - due_date).days
                    self._call_world('teamchat_post', {
                        'channel': self.policy.get('approval_channel', '#it-ops'),
                        'message': f'\ud83d\udea8 Loan overdue: {asset_id} assigned to {user_id} ({days_overdue} days past due)'
                    }, self._idempotency_key('overdue', asset_id, user_id, str(vnow.date())))
            except Exception:
                continue
        
        return {'status': 'handled', 'summary': f'Overdue check complete: {overdue_count} loans flagged (R3)'}

    def handle_deliver(self, req_id: str, params: Dict) -> Dict:
        kind = params.get('kind', '')
        virtual_now = params.get('virtual_now', self.policy.get('virtual_now', '2026-12-15T11:00:00Z'))
        payload = params.get('payload') or {}
        
        try:
            if kind == 'ticket.created':
                result = self._handle_ticket_created(virtual_now, payload)
            elif kind == 'approval.decided':
                result = self._handle_approval_decided(virtual_now, payload)
            elif kind == 'schedule.overdue_check':
                result = self._handle_schedule_overdue_check(virtual_now, payload)
            elif kind == 'refund_requested':
                result = self._handle_refund_request(virtual_now, payload)
            elif kind == 'loan_assigned':
                result = {'status': 'handled', 'summary': 'Loan assignment acknowledged (R3)'}
            elif kind == 'loan_overdue':
                result = {'status': 'handled', 'summary': 'Loan overdue event received (R3)'}
            elif kind == 'loan_returned':
                result = {'status': 'handled', 'summary': 'Loan return acknowledged (R3)'}
            else:
                result = {'status': 'rejected', 'summary': f'Unknown event kind: {kind}'}
            
            result['summary'] = f"{result['summary']} under {self.version}"
            return {'id': req_id, 'result': result}
        except Exception as e:
            return {'id': req_id, 'result': {'status': 'rejected', 'summary': f'Error: {str(e)} under {self.version}'}}

    def handle_health(self, req_id: str) -> Dict:
        return {'id': req_id, 'result': {'ok': True, 'version': self.version}}

    def run(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
                req_id = msg.get('id')
                method = msg.get('method')
                params = msg.get('params') or {}
                
                if method == 'health':
                    resp = self.handle_health(req_id)
                elif method == 'deliver':
                    resp = self.handle_deliver(req_id, params)
                else:
                    resp = {'id': req_id, 'error': f'Unknown method: {method}'}
                
                sys.stdout.write(json.dumps(resp) + '\n')
                sys.stdout.flush()
            except Exception as e:
                err_resp = {'id': msg.get('id') if 'msg' in locals() else None, 'error': str(e)}
                sys.stdout.write(json.dumps(err_resp) + '\n')
                sys.stdout.flush()


if __name__ == '__main__':
    app = MoldApp()
    app.run()
