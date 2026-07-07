<?php
// Cho phép CORS nếu bạn muốn gọi từ trình duyệt (tùy chọn)
header("Access-Control-Allow-Origin: *");
header("Access-Control-Allow-Methods: POST");
header("Access-Control-Allow-Headers: Content-Type");

function respond_json_error($statusCode, $message) {
    http_response_code($statusCode);
    header('Content-Type: application/json; charset=utf-8');
    echo json_encode(["error" => $message]);
    exit;
}

// Chỉ nhận phương thức POST gửi đến proxy
if ($_SERVER['REQUEST_METHOD'] !== 'POST') {
    respond_json_error(405, "Chỉ hỗ trợ phương thức POST để gọi Proxy");
}

// Đọc nội dung JSON từ Body
$requestBody = file_get_contents('php://input');
$data = json_decode($requestBody, true);

// Kiểm tra xem đã truyền URL chưa
if (!$data || empty($data['url'])) {
    respond_json_error(400, "Thiếu tham số 'url' trong body");
}

$targetUrl = $data['url'];
$method = strtoupper($data['method'] ?? 'GET'); // Mặc định là GET nếu không truyền
$jsonPayload = isset($data['json']) ? json_encode($data['json']) : null;

// Khởi tạo cURL để gọi tới hệ thống đích (ví dụ: vbpl.vn)
$ch = curl_init($targetUrl);
curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
curl_setopt($ch, CURLOPT_CUSTOMREQUEST, $method);

// Giả lập Headers như một trình duyệt thật để tránh bị chặn
$headers = [
    'Accept: */*',
    'User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
];

// Nếu là POST và có data JSON, cấu hình thêm payload
if ($method === 'POST' && $jsonPayload) {
    curl_setopt($ch, CURLOPT_POSTFIELDS, $jsonPayload);
    $headers[] = 'Content-Type: application/json';
    $headers[] = 'Content-Length: ' . strlen($jsonPayload);
}

curl_setopt($ch, CURLOPT_HTTPHEADER, $headers);

curl_setopt($ch, CURLOPT_FOLLOWLOCATION, true);
curl_setopt($ch, CURLOPT_TIMEOUT, 120);

// Thực thi lệnh gọi
$response = curl_exec($ch);
$httpCode = curl_getinfo($ch, CURLINFO_HTTP_CODE);
$contentType = curl_getinfo($ch, CURLINFO_CONTENT_TYPE);
$error = curl_error($ch);
curl_close($ch);

// Xử lý lỗi nếu kết nối thất bại
if ($error) {
    respond_json_error(500, "Lỗi kết nối từ Proxy: " . $error);
}

// Trả về đúng HTTP Code và nội dung từ server đích
http_response_code($httpCode);
if ($contentType) {
    header("Content-Type: $contentType");
}
echo $response;
?>
